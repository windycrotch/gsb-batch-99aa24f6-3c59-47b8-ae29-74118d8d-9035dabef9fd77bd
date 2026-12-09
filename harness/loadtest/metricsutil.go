package main

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// scrapeMetrics fetches Prometheus text exposition from addr and returns
// metric name -> (labels signature -> value). Only the simple label sets we
// need are parsed.
func scrapeMetrics(metricsAddr string) (map[string]map[string]float64, error) {
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(fmt.Sprintf("http://%s/metrics", metricsAddr))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	out := make(map[string]map[string]float64)
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, labels, val, ok := parseMetricLine(line)
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(val, 64)
		if err != nil {
			continue
		}
		if out[name] == nil {
			out[name] = make(map[string]float64)
		}
		out[name][labels] = v
	}
	return out, nil
}

// parseMetricLine parses `name{l="v",...} 1.23` or `name 1.23`.
func parseMetricLine(line string) (name, labels, value string, ok bool) {
	sp := strings.IndexByte(line, ' ')
	var head, rest string
	if sp >= 0 {
		head = line[:sp]
		rest = strings.TrimSpace(line[sp+1:])
	} else {
		head = line
	}
	if i := strings.IndexByte(head, '{'); i >= 0 {
		name = head[:i]
		labels = head[i+1 : len(head)-1] // strip closing '}'
	} else {
		name = head
		labels = ""
	}
	// Value may have a timestamp after it; take first token.
	if f := strings.Fields(rest); len(f) > 0 {
		value = f[0]
	} else {
		value = rest
	}
	if name == "" || value == "" {
		return "", "", "", false
	}
	return name, labels, value, true
}

// labelValue extracts a label value from a raw label string like
// `role="replica",address="127.0.0.1:5434"`.
func labelValue(labels, key string) string {
	prefix := key + `="`
	for _, part := range strings.Split(labels, ",") {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, prefix) {
			return strings.TrimSuffix(part[len(prefix):], `"`)
		}
	}
	return ""
}

// gaugeForAddress returns the value of a gauge/counter vec series matching
// role+address labels.
func metricForBackend(m map[string]map[string]float64, metric, role, addr string) (float64, bool) {
	series, ok := m[metric]
	if !ok {
		return 0, false
	}
	for labels, v := range series {
		if labelValue(labels, "role") == role && labelValue(labels, "address") == addr {
			return v, true
		}
	}
	return 0, false
}

func waitMetricsUp(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		if _, err := scrapeMetrics(addr); err == nil {
			return nil
		} else {
			lastErr = err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("metrics endpoint %s not up: %w", addr, lastErr)
}
