package warnlist

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coredns/coredns/request"

	"github.com/coredns/coredns/plugin"
	"github.com/coredns/coredns/plugin/metrics"
	clog "github.com/coredns/coredns/plugin/pkg/log"

	"github.com/miekg/dns"
)

// pluginName is the name under which the plugin is registered with CoreDNS.
const pluginName = "warnlist"

// Define log to be a logger with the plugin name in it. This way we can just use log.Info and
// friends to log.
var log = clog.NewWithPlugin(pluginName)

// WarnlistPlugin is a plugin which counts requests to warnlisted domains.
//
// The warnlist served to queries is an immutable snapshot published through an
// atomic pointer (current). A refresh builds a complete new snapshot off to the
// side and only swaps the pointer after the build succeeded, so every query
// observes exactly one complete version: the previous one or the new one, never
// a partially built or empty list.
//
// The legacy warnlist/lastReloadTime/serverName/quit fields are retained so
// that direct struct construction used by the original tests and external
// embedders keeps compiling and working; the production setup path creates the
// plugin through newWarnlistPlugin and drives the atomic coordinator.
type WarnlistPlugin struct {
	Next    plugin.Handler
	Options PluginOptions

	// warnlist is the legacy directly-held list. In the setup path it mirrors
	// the published snapshot for compatibility; ServeDNS prefers the atomic
	// snapshot pointer whenever it is set.
	warnlist       Warnlist
	lastReloadTime time.Time
	serverName     string
	quit           chan bool

	// current is the complete warnlist version served to queries.
	current atomic.Pointer[snapshot]

	// Lifecycle and cancellation.
	ctx          context.Context
	cancel       context.CancelFunc
	loopDone     chan struct{}
	shutdownDone chan struct{}
	started      atomic.Bool
	shutdownOnce sync.Once
	initOnce     sync.Once

	// stateMu guards closed, gen, reloadAt/lastReloadTime and the label sets'
	// bookkeeping. Query metric writes take a read lock so Shutdown can drain
	// them and then prevent new ones.
	stateMu   sync.RWMutex
	closed    bool
	gen       int64
	gaugedGen atomic.Int64
	lastOK    atomic.Bool
	reloadAt  time.Time

	// Labels known from the listener configuration plus labels seen on queries.
	configLabels []string
	knownServers sync.Map // string -> struct{}
	lastServer   atomic.Pointer[string]
}

// ServeDNS implements the plugin.Handler interface. This method gets called when warnlist is used
// in a Server.
func (wp *WarnlistPlugin) ServeDNS(ctx context.Context, w dns.ResponseWriter, r *dns.Msg) (int, error) {
	req := request.Request{W: w, Req: r}
	server := metrics.WithServer(ctx)

	if snap := wp.current.Load(); snap != nil {
		return wp.serveAtomic(ctx, w, req, server, snap)
	}

	// Compatibility path for plugins constructed as
	// WarnlistPlugin{Next: ..., warnlist: <built list>} without the coordinator.
	return wp.serveLegacy(ctx, w, req, server)
}

// serveAtomic runs the lookup against one published snapshot for the whole
// query, so the check and every metric that follows describe a single complete
// list version.
func (wp *WarnlistPlugin) serveAtomic(ctx context.Context, w dns.ResponseWriter, req request.Request, server string, snap *snapshot) (int, error) {
	wp.observeServer(server)

	// See if the requested domain is in the cache. The snapshot is immutable
	// and never mutated after publication, so the lookup needs no lock.
	retrievalStart := time.Now()
	hit := snap.warnlist.Contains(req.Name())
	checkDuration := time.Since(retrievalStart)

	wp.recordQueryMetrics(server, req.IP(), req.Name(), checkDuration, hit, snap)

	if hit {
		// Warn and increment the counter for the hit
		log.Warning("host ", req.IP(), " requested warnlisted domain: ", req.Name())
	}

	// Wrap the response when it returns from the next plugin
	pw := NewResponsePrinter(w)

	// Call next plugin (if any).
	return plugin.NextOrFailure(wp.Name(), wp.Next, ctx, pw, req.Req)
}

// serveLegacy preserves the original query behaviour for directly constructed
// plugins that do not use the atomic coordinator.
func (wp *WarnlistPlugin) serveLegacy(ctx context.Context, w dns.ResponseWriter, req request.Request, server string) (int, error) {
	if wp.warnlist != nil {
		// See if the requested domain is in the cache
		retrievalStart := time.Now()
		hit := wp.warnlist.Contains(req.Name())

		// Record the duration for the query
		warnlistCheckDuration.WithLabelValues(server).Observe(time.Since(retrievalStart).Seconds())

		if hit {
			// Warn and increment the counter for the hit
			warnlistCount.WithLabelValues(server, req.IP(), req.Name()).Inc()
			log.Warning("host ", req.IP(), " requested warnlisted domain: ", req.Name())
		}

		// Update the current warnlist size metric
		warnlistSize.WithLabelValues(server).Set(float64(wp.warnlist.Len()))
	} else {
		log.Warning("no warnlist has been loaded")
		// Update the current warnlist size metric to 0
		warnlistSize.WithLabelValues(server).Set(float64(0))
	}

	// Update the server name from context if it has changed
	if server != wp.serverName {
		wp.serverName = server
	}

	// Wrap the response when it returns from the next plugin
	pw := NewResponsePrinter(w)

	// Call next plugin (if any).
	return plugin.NextOrFailure(wp.Name(), wp.Next, ctx, pw, req.Req)
}

// Name implements the Handler interface.
func (wp *WarnlistPlugin) Name() string { return pluginName }

// ResponsePrinter wraps a dns.ResponseWriter and will let the plugin inspect the response.
type ResponsePrinter struct {
	dns.ResponseWriter
}

// NewResponsePrinter returns ResponseWriter.
func NewResponsePrinter(w dns.ResponseWriter) *ResponsePrinter {
	return &ResponsePrinter{ResponseWriter: w}
}

// WriteMsg calls the underlying ResponseWriter's WriteMsg method and handles our future response logic.
func (r *ResponsePrinter) WriteMsg(res *dns.Msg) error {
	return r.ResponseWriter.WriteMsg(res)
}
