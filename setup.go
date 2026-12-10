package warnlist

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"time"

	"github.com/coredns/coredns/core/dnsserver"
	"github.com/coredns/coredns/plugin"

	"github.com/coredns/caddy"
)

const MaxJitterPercent = 30

// PluginOptions stores the configuration options given in the corefile
type PluginOptions struct {
	DomainSource     string
	DomainSourceType string
	FileFormat       string
	MatchSubdomains  bool
	ReloadPeriod     time.Duration
}

// init registers this plugin.
func init() { plugin.Register(pluginName, setup) }

// setup is the function that gets called when the config parser sees the token "warnlist". Setup is responsible
// for parsing any extra options the plugin may have. The first token this function sees is "warnlist".
func setup(c *caddy.Controller) error {

	options, err := parseArguments(c)
	if err != nil {
		log.Error("Unable to parse arguments: ", err)
		return err
	}

	// Build the initial cache before registering the plugin: the first list
	// must be complete or the server must not start with an empty warnlist.
	initial, err := buildCacheFromSource(context.Background(), options)
	if err != nil {
		return err
	}

	config := dnsserver.GetConfig(c)
	wp := newWarnlistPlugin(options, initial, serverLabelsFromConfig(config))

	// Start the single reload loop when the server starts (including Corefile
	// restarts). A configuration that is parsed but never started leaves no
	// background goroutine behind.
	c.OnStartup(func() error {
		wp.start()
		return nil
	})

	// Stop the reload loop and wait for an in-flight refresh on every shutdown,
	// including a Corefile reload where a fresh plugin instance takes over.
	// Shutdown is idempotent, so registering it on both hooks is safe.
	c.OnShutdown(func() error {
		wp.Shutdown()
		return nil
	})
	c.OnFinalShutdown(func() error {
		wp.Shutdown()
		return nil
	})

	dnsserver.GetConfig(c).AddPlugin(func(next plugin.Handler) plugin.Handler {
		wp.Next = next
		return wp
	})

	// All OK, return a nil error.
	return nil
}

// serverLabelsFromConfig derives the Prometheus server labels used by
// metrics.WithServer on the query path, which is the server's listening
// address in the form "<transport>://<host>:<port>" (for example
// "dns://:53" or "dns://127.0.0.1:53"). Deriving them up front lets periodic
// reload bookkeeping report on the exact same series even before the first
// query arrives. The formatting mirrors dnsserver.groupConfigsByListenAddr.
func serverLabelsFromConfig(config *dnsserver.Config) []string {
	if config == nil {
		return nil
	}

	hosts := config.ListenHosts
	if len(hosts) == 0 {
		hosts = []string{""}
	}

	port := config.Port
	if port == "" {
		port = dnsserver.Port
	}

	transport := config.Transport
	if transport == "" {
		transport = "dns"
	}

	labels := make([]string, 0, len(hosts))
	for _, host := range hosts {
		addr, err := net.ResolveTCPAddr("tcp", net.JoinHostPort(host, port))
		if err != nil {
			// Fall back to the plain joined form rather than dropping the label.
			labels = append(labels, transport+"://"+net.JoinHostPort(host, port))
			continue
		}
		labels = append(labels, transport+"://"+addr.String())
	}
	return dedupeLabels(labels)
}

func parseArguments(c *caddy.Controller) (PluginOptions, error) {
	c.Next() // 0th token is the name of this plugin

	options := PluginOptions{}

	// Match subdomains by default
	options.MatchSubdomains = true

	for c.NextBlock() {
		if err := parseBlock(c, &options); err != nil {
			return options, err
		}
	}

	// Check that a source for the warnlist was given
	if options.DomainSource == "" {
		log.Error("domain warnlist file or url is required")
		return options, plugin.Error(pluginName, c.ArgErr())
	}

	// Check that the specified file format is valid
	valid := false
	for _, t := range []string{DomainFileFormatHostfile, DomainFileFormatTextList} {
		if options.FileFormat == t {
			valid = true
		}
	}
	if !valid {
		return options, plugin.Error(pluginName, c.Errf("unknown file format: %s", options.FileFormat))
	}

	return options, nil
}

// Parses the configuration lines following our plugin declaration in the Corefile
func parseBlock(c *caddy.Controller, options *PluginOptions) error {
	switch c.Val() {
	case "file":
		if !c.NextArg() {
			return c.ArgErr()
		}
		options.DomainSource = c.Val()
		options.DomainSourceType = DomainSourceTypeFile
		if !c.NextArg() {
			return c.ArgErr()
		}
		options.FileFormat = c.Val()
		log.Infof("Using domain warnlist file: %s with format %s", options.DomainSource, options.FileFormat)

	case "match_subdomains":
		if !c.NextArg() {
			return c.ArgErr()
		}
		matchBool, err := strconv.ParseBool(c.Val())
		if err != nil {
			log.Error("unable to parse match_subdomain setting (must be true or false")
			return c.ArgErr()
		}
		options.MatchSubdomains = matchBool
		if options.MatchSubdomains {
			log.Infof("matching subdomains")
		} else {
			log.Infof("not matching subdomains")
		}

	case "url":
		if !c.NextArg() {
			return c.ArgErr()
		}
		if options.DomainSource != "" {
			return c.Err("file argument was already specified. Plugin can use either 'file' or 'url' option, but not both")
		}
		options.DomainSource = c.Val()
		options.DomainSourceType = DomainSourceTypeURL
		if !c.NextArg() {
			return c.ArgErr()
		}
		options.FileFormat = c.Val()
		log.Infof("Using domain warnlist url: %s with format %s", options.DomainSource, options.FileFormat)

	case "reload":
		if !c.NextArg() {
			return c.ArgErr()
		}

		t, err := time.ParseDuration(c.Val())
		if err != nil {
			log.Error("unable to parse reload duration")
			return c.ArgErr()
		}
		t = jitter(t)
		options.ReloadPeriod = t
		log.Infof("Using reload period of: %s", options.ReloadPeriod)
	}

	return nil
}

func jitter(t time.Duration) time.Duration {
	// Get the max jitter as a duration.
	maxJitter, err := time.ParseDuration(fmt.Sprintf("%dms", t.Milliseconds()/MaxJitterPercent))
	if err != nil {
		log.Warningf("Failed to calculate jitter: %s", err)
		return t
	}

	// Calcluate the minimum time we have to wait.
	minDuration := t - maxJitter

	// Set the final duration to the min + a random duration between 0 and our max jitter.
	return minDuration + time.Duration(rand.Int63n(int64(maxJitter))) // nolint:gosec // rand not used for crypto.
}
