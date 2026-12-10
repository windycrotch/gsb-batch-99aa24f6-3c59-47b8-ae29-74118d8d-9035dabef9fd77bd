package warnlist

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	DomainFileFormatHostfile = "hostfile"
	DomainFileFormatTextList = "text"
	DomainSourceTypeFile     = "file"
	DomainSourceTypeURL      = "url"
)

// domainSourceHTTPClient is shared by every URL backed warnlist. The timeout is
// a backstop for a provider that accepts a connection but never finishes the
// response; the per-refresh context still aborts the request immediately when
// the plugin shuts down.
var domainSourceHTTPClient = &http.Client{Timeout: 30 * time.Second}

// openDomainSource opens the configured source. Opening is synchronous, so an
// unreadable file, an unreachable URL or a non-200 response is reported to the
// caller instead of silently producing an empty or partial warnlist. The
// returned reader and closer must be released by the caller.
func openDomainSource(ctx context.Context, source string, sourceType string) (io.Reader, io.Closer, error) {
	switch sourceType {
	case DomainSourceTypeFile:
		log.Infof("Loading from file: %s", source)
		file, err := os.Open(source) // nolint: gosec // source comes from the operator-controlled Corefile
		if err != nil {
			return nil, nil, err
		}
		return file, file, nil
	case DomainSourceTypeURL:
		log.Infof("Loading from URL: %s", source)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
		if err != nil {
			return nil, nil, err
		}
		resp, err := domainSourceHTTPClient.Do(req) // nolint: gosec // source comes from the operator-controlled Corefile
		if err != nil {
			return nil, nil, err
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			return nil, nil, fmt.Errorf("fetching %s: unexpected status %s", source, resp.Status)
		}
		return resp.Body, resp.Body, nil
	default:
		return nil, nil, fmt.Errorf("unknown source type: %s", sourceType)
	}
}

// scanDomains streams the domains found in source to emit, one normalised fully
// qualified name (trailing dot added when missing). It stops as soon as ctx is
// cancelled or emit returns an error, and it returns the scanner error when the
// read fails part way through, so a truncated source can never be mistaken for
// a complete list.
func scanDomains(ctx context.Context, source io.Reader, sourceFormat string, emit func(domain string) error) error {
	scanner := bufio.NewScanner(source)
	// Domain lines are short in practice, but hostfile comments or unusual
	// entries can exceed the default 64KiB token limit.
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)

	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}

		domain := strings.TrimSpace(scanner.Text())
		if domain == "" || strings.HasPrefix(domain, "#") {
			// Skip empty and comment lines.
			continue
		}

		if sourceFormat == DomainFileFormatHostfile {
			// Hostfile format:   127.0.0.1  some.host
			fields := strings.Fields(domain)
			if len(fields) < 2 {
				log.Warningf("skipping malformed hostfile line: %q", domain)
				continue
			}
			domain = fields[1]
		}

		// Assume all domains are global origin, with trailing dot (e.g. example.com.).
		if !strings.HasSuffix(domain, ".") {
			domain += "."
		}

		if err := emit(domain); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("reading domain source: %w", err)
	}
	return nil
}

// domainsFromSource keeps the original channel-based entry point for callers
// and tests written against the baseline API. It opens the source synchronously
// and streams normalised domains through the returned channel; the channel is
// closed and the source released when the scan finishes. The production refresh
// path uses buildCacheFromSource with a cancellable context instead.
func domainsFromSource(source string, sourceType string, sourceFormat string) (chan string, error) {
	reader, closer, err := openDomainSource(context.Background(), source, sourceType)
	if err != nil {
		return nil, err
	}

	c := make(chan string)
	go func() {
		defer close(c)
		defer closer.Close() //nolint:errcheck

		scanErr := scanDomains(context.Background(), reader, sourceFormat, func(domain string) error {
			c <- domain
			return nil
		})
		if scanErr != nil {
			log.Error(scanErr)
		}
	}()

	return c, nil
}
