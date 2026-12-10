# warnlist

## Name

*warnlist* - logs and counts requests for domains on a periodically refreshed warnlist without blocking them.

## Description

CoreDNS plugin which periodically updates a cache of domains, and exposes metrics and logs when a listed domain is requested. It does not block the request. This plugin is intended to facilitate low-noise alerting based on DNS requests for known malicious domains.

This plugin was previously referred to as `malicious-domains`.

## Refresh semantics

Every refresh builds a **complete new list** from the configured source off to the side (including parsing and building the matching index). The new version is published with a single atomic pointer swap only after the whole build succeeds. Queries load the published pointer once and then look up that immutable version, so a query always sees exactly one complete list — the previous version or the new one — never a half-built or empty list.

If the source is unreachable, returns a non-200 status, the read fails part way through, or the build fails, the refresh is counted as a failure and the previous list keeps serving. The failure counter, the current size gauge and the last-success timestamp always describe the version actually in service; a failed refresh does not move the last-success timestamp or the last-refresh status.

On process shutdown (SIGTERM/SIGINT or a Corefile reload), the reload loop is stopped: an in-flight refresh is cancelled through its context (the HTTP request and the line scan abort) and the loop waits for it to exit before shutdown completes. Shutdown is idempotent, and no metric writes or list swaps happen after shutdown has started. Repeated failures never create extra goroutines: a single background loop performs refreshes one at a time.

The default `match_subdomains true` index is a label-boundary suffix map with the same matching semantics as the radix tree (a look-alike suffix such as `devil.com` for a listed `evil.com` does not match). Its linear build keeps a 50,000-domain full refresh well below two seconds; the radix implementation remains available in the package.

## Usage

Giant Swarm publishes a CoreDNS image with this plugin compiled in at `gsoci.azurecr.io/giantswarm/coredns-warnlist-plugin:<version>`, tagged per release (see the [releases](https://github.com/giantswarm/coredns-warnlist-plugin/releases)).
It is built from the upstream CoreDNS release pinned in `go.mod` plus this plugin; it is not an official CoreDNS image and may lag behind upstream.

The image runs as the distroless `nonroot` user (uid 65532) and the binary carries the
`cap_net_bind_service` file capability, like the upstream CoreDNS image, so it can listen
on port 53 without `runAsUser: 0` or a `net.ipv4.ip_unprivileged_port_start` sysctl.

Alternatively, you can build an image yourself from the upstream codebase using the instructions in the **Compilation** section below.

## Syntax

The `warnlist` plugin takes the following arguments:

- the source type for the warnlist: either `url` or `file`
- the path to the source: either a url or file path
- the format of the file to expect: either `hostfile` or `text` (see below)
- the reload period: an optional Go Duration after which time (+/- 30% jitter) the warnlist will be regenerated*
- whether or not to match subdomains: `true` (default) or `false` (see [Subdomains](#subdomains))

\* when automatically reloading from a URL, please be friendly to the service hosting the file.

In your Corefile, the plugin options follow the format:

```
    warnlist {
        <source type> <source path> <file format>
        reload <reload period>
        match_subdomains <true | false>
    }
```

Sample Corefile configuration snippet (URL):
```
    warnlist {
        url https://urlhaus.abuse.ch/downloads/hostfile/ hostfile
        reload 60m
    }
```

Sample Corefile configuration snippet (file):
```
    warnlist {
        file domains.txt text
        reload 5m
        match_subdomains true
    }
```

## File Format

The plugin can read files either as a list of individual domains (text mode) or in a hostfile format.
Both formats treat lines starting with `#` as comments and will disregard them.
Each domain is assumed to be a FQDN from the global origin (i.e. names are transformed to include a trailing `.` if one is not present).

In `text` mode, the domain file should include one domain name per line.

`text` Mode Sample:

```
example.org
somethingbad.biz
onlydanger.us
```

`hostfile` Mode Sample (from `abuse.ch`):

```
################################################################
# abuse.ch URLhaus Host file                                   #
# Last updated: 2020-06-24 14:05:05 (UTC)                      #
#                                                              #
# Terms Of Use: https://urlhaus.abuse.ch/api/                  #
# For questions please contact urlhaus [at] abuse.ch           #
################################################################
#
127.0.0.1	123evdenevenakliyat.com
127.0.0.1	1home.az
127.0.0.1	1sp1d.club
127.0.0.1	1sp2d.club
127.0.0.1	1sp3d.club
```

## Subdomains

This plugin can optionally check requests for subdomains of those explicitly listed on the warnlist. For example, using a warnlist containing `very.evil`, requesting `something.very.evil` would also trigger a match.

This feature (enabled by default) uses a label-boundary suffix index: each listed domain is stored in a map and a query matches on an exact name or one of its label-boundary parent domains. This gives the same boundary-correct semantics as a radix tree while building in linear time with far fewer allocations, which keeps refresh and query latency low at 50,000 entries. A copy-on-write radix backend (`NewRadixWarnlist`) is still part of the package and covered by tests.

## Compilation

This plugin is compiled using a Go wrapper architecture. Instead of modifying the upstream CoreDNS source code and patching `plugin.cfg`, we import CoreDNS and the `warnlist` plugin in our own `main.go`.

An alternative way to consume this plugin is by adding it to [plugin.cfg](https://github.com/coredns/coredns/blob/master/plugin.cfg) and recompiling coredns. This was previously the only and default method.

~~~
...
errors:errors
log:log
warnlist:github.com/giantswarm/coredns-warnlist-plugin  # Add this line
dnstap:dnstap
acl:acl
...
~~~

Both approaches are [detailed on coredns.io](https://coredns.io/2017/07/25/compile-time-enabling-or-disabling-plugins/#build-with-compile-time-configuration-file).

Then you can compile coredns with:

```shell script
go build -o coredns ./cmd/coredns
```

You can then run the compiled `coredns` binary locally with `./coredns -dns.port "1053"`

`make build` works as well and writes `coredns-warnlist-plugin` (it needs `gitsemver` on the PATH to stamp the version).
`make test` runs the unit tests with the race detector if a C toolchain is available.

### Local development

To compile using a local copy of the plugin, clone `github.com/coredns/coredns`, modify plugin.cfg as described above, and add a `replace` directive to `go.mod`:
```
replace github.com/giantswarm/coredns-warnlist-plugin => /path/to/go/src/github.com/giantswarm/coredns-warnlist-plugin
```

## Metrics

If monitoring is enabled (via the *prometheus* plugin) the following metrics are exported.
All names carry the CoreDNS namespace and this plugin's subsystem, `coredns_warnlist_`, followed by the metric name; the full series names are:

* `coredns_warnlist_warnlist_hits_total{server, requestor, domain}` - counts requests for warnlisted domains
* `coredns_warnlist_warnlist_failed_reloads_count{server}` - counts failed warnlist reloads (a counter despite the `_count` suffix, kept for compatibility)
* `coredns_warnlist_warnlist_cache_check_duration_seconds{server}` - summary of the time taken to check the warnlist
* `coredns_warnlist_warnlist_warnlisted_items_count{server}` - current number of domains in the warnlist version being served
* `coredns_warnlist_warnlist_last_successful_reload_timestamp_seconds{server}` - Unix timestamp of the most recent fully successful refresh; unchanged by failed refreshes and initialised by the successful startup build
* `coredns_warnlist_warnlist_last_reload_successful{server}` - `1` if the most recent refresh attempt built and published a complete list, `0` if it failed and the previous list was retained

The `server` label indicates which server handled the request, `requestor` contains client IP, and `domain` the requested name.
Both `requestor` and `domain` are unbounded label sets; on a busy resolver facing many distinct malicious names, expect the hits series to grow accordingly.

See the *metrics* plugin for more details.

By default, you can see the exported Prometheus metrics at `http://localhost:9153/metrics` when `coredns` is running.

## Ready

This plugin reports readiness to the ready plugin. It will be immediately ready.

## Examples

Sample Corefile

~~~ corefile
. {
    log
    warnlist {
        url https://urlhaus.abuse.ch/downloads/hostfile/ hostfile
        reload 60m
    }
    prometheus
    forward . /etc/resolv.conf
}
~~~

If running the server locally on port 1053, you can use
`dig +nocmd @localhost mx example.org -p1053 +noall +additional +tcp`
to send a request.
Using the domain warnlist above, this will trigger a warnlist hit.

## Also See

See the [manual](https://coredns.io/manual).

[iradix]: https://github.com/hashicorp/go-immutable-radix/
