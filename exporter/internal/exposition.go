package internal

import (
	"cmp"
	_ "embed"
	"io"
	"slices"
	"sort"
	"strings"
	"sync"
	"text/template"
)

type (
	Metrics struct {
		mu sync.Mutex

		metrics        metrics
		fixMetricNames bool
	}

	// metrics is a map from the metric short name to a Metric.
	metrics map[string]*Metric

	Metric struct {
		Name string
		Help string
		Type string

		Samples Samples
	}

	Samples []Sample

	Sample struct {
		Labels Labels
		Value  string
	}

	Labels []Label

	Label struct {
		Key   string
		Value string
	}
)

func NewMetrics(fixMetricNames bool) Metrics {
	return Metrics{
		metrics:        make(metrics, len(_help)),
		fixMetricNames: fixMetricNames,
	}
}

// GetOrInit returns the metric for metricName, creating it on first use.  It is
// safe for concurrent use: within one scrape every per-netns worker goroutine
// appends to the same Metrics set.
func (mm *Metrics) GetOrInit(prefix, metricType, metricName string) *Metric {
	mm.mu.Lock()
	defer mm.mu.Unlock()

	if m, ok := mm.metrics[metricName]; ok {
		return m
	}

	var suffix string
	if mm.fixMetricNames {
		suffix = "_total"

		if metricType == "gauge" {
			suffix = "_current"
		}
	}

	m := &Metric{
		Name: prefix + "_" + metricName + suffix,
		Help: _help[metricName],
		Type: metricType,
	}

	mm.metrics[metricName] = m

	return m
}

// AddSample appends a sample to the named metric, creating it on first use.
// Safe for concurrent use.
func (mm *Metrics) AddSample(prefix, metricType, metricName string, labels Labels, value string) {
	m := mm.GetOrInit(prefix, metricType, metricName)

	mm.mu.Lock()
	defer mm.mu.Unlock()

	m.Samples = append(m.Samples, Sample{Labels: labels, Value: value})

	// Keep each metric's sample order independent of goroutine scheduling.
	slices.SortFunc(m.Samples, SamplesCmp)
}

// GatherScrapeErrors appends the scrape's error counter metric.  The scrape
// owns both objects, so the counter set is only read after every per-netns
// worker has finished.
func (mm *Metrics) GatherScrapeErrors(prefix string, scrapeErrors *ScrapeErrors) {
	var suffix string

	if mm.fixMetricNames {
		suffix = "_total"
	}

	m := &Metric{
		Name:    prefix + "_scrape_error" + suffix,
		Help:    _help["scrape_error"],
		Type:    "counter",
		Samples: scrapeErrors.Samples(),
	}

	mm.mu.Lock()
	defer mm.mu.Unlock()

	mm.metrics["scrape_error"] = m
}

// WriteTo renders the exposition in a stable order, so identical scrape inputs
// always produce identical response bytes.
func (mm *Metrics) WriteTo(w io.Writer) (int64, error) {
	mm.mu.Lock()
	defer mm.mu.Unlock()

	return mm.metrics.WriteTo(w)
}

func (mm metrics) WriteTo(w io.Writer) (n int64, err error) {
	// Write out metrics sorted, because that generates less
	// headache when debugging the output à la `watch curl`.
	names := make([]string, 0, len(mm))
	for name := range mm {
		names = append(names, name)
	}

	sort.Strings(names)

	for _, name := range names {
		m := mm[name]

		if len(m.Samples) == 0 {
			continue
		}

		n2, err := m.WriteTo(w)
		n += n2

		if err != nil {
			return n, err
		}
	}

	return n, err
}

func (m *Metric) WriteTo(w io.Writer) (n int64, err error) {
	cw := countWriter{w: w}
	err = _expositionTmpl.Execute(&cw, m)

	return cw.count, err
}

func (ll Labels) String() string {
	labels := make([]string, len(ll))
	for i, l := range ll {
		labels[i] = l.String()
	}

	return strings.Join(labels, ",")
}

func (l Label) String() string {
	return l.Key + `="` + l.Value + `"`
}

func SamplesCmp(i, j Sample) int {
	return cmp.Or(
		cmp.Compare(len(i.Labels), len(j.Labels)),
		func() int {
			for li := range i.Labels {
				if x := cmp.Or(
					strings.Compare(i.Labels[li].Key, j.Labels[li].Key),
					strings.Compare(i.Labels[li].Value, j.Labels[li].Value),
				); x != 0 {
					return x
				}
			}

			return 0
		}(),
		cmp.Compare(i.Value, j.Value),
	)
}

// TODO(jwkohnen): improve help texts!
var _help = map[string]string{
	"found":          "Total of conntrack found",
	"invalid":        "Total of conntrack invalid",
	"ignore":         "Total of conntrack ignore",
	"insert":         "Total of conntrack insert",
	"insert_failed":  "Total of conntrack insert_failed",
	"drop":           "Total of conntrack drop",
	"early_drop":     "Total of conntrack early_drop",
	"error":          "Total of conntrack error",
	"search_restart": "Total of conntrack search_restart",
	"count":          "Total of conntrack count",
	"scrape_error":   "Total of error when calling/parsing conntrack command",
}

type countWriter struct {
	w     io.Writer
	count int64
}

func (c *countWriter) Write(p []byte) (n int, err error) {
	n, err = c.w.Write(p)
	c.count += int64(n)

	return n, err
}

var (
	_expositionTmpl = template.Must(template.New("exposition").Parse(_tmpl))

	//go:embed exposition.tmpl
	_tmpl string
)
