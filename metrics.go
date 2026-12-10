package warnlist

import (
	"github.com/coredns/coredns/plugin"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// labelServer is the metric label carrying the CoreDNS server name.
const labelServer = "server"

var warnlistCount = promauto.NewCounterVec(prometheus.CounterOpts{
	Namespace: plugin.Namespace,
	Subsystem: pluginName,
	Name:      "warnlist_hits_total",
	Help:      "Counter of the number of requests made to warnlisted domains.",
}, []string{labelServer, "requestor", "domain"})

var warnlistCheckDuration = promauto.NewSummaryVec(prometheus.SummaryOpts{
	Namespace: plugin.Namespace,
	Subsystem: pluginName,
	Name:      "warnlist_cache_check_duration_seconds",
	Help:      "Summary of the average duration required to check the cache for a warnlisted domain.",
}, []string{labelServer})

var warnlistSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Namespace: plugin.Namespace,
	Subsystem: pluginName,
	Name:      "warnlist_warnlisted_items_count",
	Help:      "Number of domains in the warnlist version currently served to queries.",
}, []string{labelServer})

var reloadsFailedCount = promauto.NewCounterVec(prometheus.CounterOpts{
	Namespace: plugin.Namespace,
	Subsystem: pluginName,
	Name:      "warnlist_failed_reloads_count",
	Help:      "Counter of the number of times the plugin has failed to reload its warnlist.",
}, []string{labelServer})

// warnlistLastReloadSuccessTimestamp reports the Unix timestamp of the most
// recent fully successful refresh (including the initial build at startup).
// It is only moved forward by a successful atomic switch, so a failed refresh
// leaves it describing the last good version. Together with
// warnlistLastReloadSuccessful it makes the last refresh outcome observable
// even across a process restart.
var warnlistLastReloadSuccessTimestamp = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Namespace: plugin.Namespace,
	Subsystem: pluginName,
	Name:      "warnlist_last_successful_reload_timestamp_seconds",
	Help:      "Unix timestamp of the last successful warnlist refresh; unchanged by failed refreshes.",
}, []string{labelServer})

// warnlistLastReloadSuccessful reports the outcome of the most recent refresh
// attempt for each server label: 1 when the latest attempt built and published
// a complete list, 0 when it failed and the previous list stayed in service.
var warnlistLastReloadSuccessful = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Namespace: plugin.Namespace,
	Subsystem: pluginName,
	Name:      "warnlist_last_reload_successful",
	Help:      "Whether the most recent warnlist refresh succeeded (1) or failed (0).",
}, []string{labelServer})
