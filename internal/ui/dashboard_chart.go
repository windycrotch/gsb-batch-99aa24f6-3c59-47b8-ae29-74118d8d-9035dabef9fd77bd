package ui

import (
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"freud/internal/db"
)

const (
	chartPreset24h    = "24h"
	chartPreset7d     = "7d"
	chartPreset30d    = "30d"
	chartPresetCustom = "custom"
)

type dashboardRangeSpec struct {
	Range       string
	Start       time.Time
	End         time.Time
	FromInput   string
	ToInput     string
	PeriodLabel string
	Hourly      bool
	StepDays    int
	FilterErr   string
}

type chartGridLine struct {
	Y      int
	LabelY int
	Value  int
}

type chartSegment struct {
	X      string
	Y      string
	Width  string
	Height string
	Class  string
}

type chartBucketView struct {
	Label     string
	ShowLabel bool
	LabelX    string
	Tooltip   string
	HitX      string
	HitWidth  string
	Success   int
	Failed    int
	Killed    int
	Running   int
	Total     int
	Segments  []chartSegment
}

type executionChartView struct {
	Range       string
	FromInput   string
	ToInput     string
	PeriodLabel string
	FilterErr   string
	HasData     bool
	Total       int
	Success     int
	Failed      int
	Killed      int
	Running     int
	SuccessRate string
	Width       int
	Height      int
	PlotLeft    int
	PlotTop     int
	PlotRight   int
	PlotBottom  int
	GridLines   []chartGridLine
	Buckets     []chartBucketView
}

func startOfLocalDay(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
}

func resolveDashboardRange(r *http.Request, now time.Time) dashboardRangeSpec {
	loc := now.Location()
	nowLocal := now.In(loc)
	today := startOfLocalDay(nowLocal)

	rawRange := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("range")))
	rawFrom := strings.TrimSpace(r.URL.Query().Get("from"))
	rawTo := strings.TrimSpace(r.URL.Query().Get("to"))

	if rawRange == "" && (rawFrom != "" || rawTo != "") {
		rawRange = chartPresetCustom
	}
	if rawRange == "" {
		rawRange = chartPreset24h
	}

	switch rawRange {
	case chartPreset7d:
		start := today.AddDate(0, 0, -6)
		end := today.AddDate(0, 0, 1)
		return dashboardRangeSpec{
			Range:       chartPreset7d,
			Start:       start,
			End:         end,
			FromInput:   start.Format("2006-01-02"),
			ToInput:     today.Format("2006-01-02"),
			PeriodLabel: "Last 7 days",
			StepDays:    1,
		}
	case chartPreset30d:
		start := today.AddDate(0, 0, -29)
		end := today.AddDate(0, 0, 1)
		return dashboardRangeSpec{
			Range:       chartPreset30d,
			Start:       start,
			End:         end,
			FromInput:   start.Format("2006-01-02"),
			ToInput:     today.Format("2006-01-02"),
			PeriodLabel: "Last 30 days",
			StepDays:    1,
		}
	case chartPresetCustom:
		spec, ok := buildCustomRange(rawFrom, rawTo, today, loc)
		if ok {
			return spec
		}
		def := default24hRange(nowLocal, loc)
		def.FilterErr = "Invalid date range; expected YYYY-MM-DD."
		return def
	default:
		return default24hRange(nowLocal, loc)
	}
}

func default24hRange(nowLocal time.Time, loc *time.Location) dashboardRangeSpec {
	end := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), nowLocal.Hour(), 0, 0, 0, loc).Add(time.Hour)
	start := end.Add(-24 * time.Hour)
	return dashboardRangeSpec{
		Range:       chartPreset24h,
		Start:       start,
		End:         end,
		FromInput:   start.Format("2006-01-02"),
		ToInput:     nowLocal.Format("2006-01-02"),
		PeriodLabel: "Last 24 hours",
		Hourly:      true,
	}
}

func buildCustomRange(rawFrom, rawTo string, today time.Time, loc *time.Location) (dashboardRangeSpec, bool) {
	if rawFrom == "" && rawTo == "" {
		return dashboardRangeSpec{
			Range:       chartPresetCustom,
			Start:       today,
			End:         today.AddDate(0, 0, 1),
			FromInput:   today.Format("2006-01-02"),
			ToInput:     today.Format("2006-01-02"),
			PeriodLabel: today.Format("2006-01-02"),
			Hourly:      true,
		}, true
	}

	var fromDay, toDay time.Time
	if rawFrom != "" {
		parsed, err := time.ParseInLocation("2006-01-02", rawFrom, loc)
		if err != nil {
			return dashboardRangeSpec{}, false
		}
		fromDay = parsed
	}
	if rawTo != "" {
		parsed, err := time.ParseInLocation("2006-01-02", rawTo, loc)
		if err != nil {
			return dashboardRangeSpec{}, false
		}
		toDay = parsed
	}
	if fromDay.IsZero() {
		fromDay = toDay
	}
	if toDay.IsZero() {
		toDay = fromDay
	}
	if fromDay.After(toDay) {
		fromDay, toDay = toDay, fromDay
	}

	start := startOfLocalDay(fromDay)
	end := startOfLocalDay(toDay).AddDate(0, 0, 1)
	days := countLocalDays(fromDay, toDay)

	periodLabel := fromDay.Format("2006-01-02")
	if days > 1 {
		periodLabel = fmt.Sprintf("%s — %s (%d d)", fromDay.Format("2006-01-02"), toDay.Format("2006-01-02"), days)
	}

	stepDays := 1
	hourly := false
	if days <= 1 {
		hourly = true
	} else if days > 62 {
		stepDays = max(7, (days+39)/40)
	}

	return dashboardRangeSpec{
		Range:       chartPresetCustom,
		Start:       start,
		End:         end,
		FromInput:   fromDay.Format("2006-01-02"),
		ToInput:     toDay.Format("2006-01-02"),
		PeriodLabel: periodLabel,
		Hourly:      hourly,
		StepDays:    stepDays,
	}, true
}

func countLocalDays(fromDay, toDay time.Time) int {
	days := 1
	cur := startOfLocalDay(fromDay)
	target := startOfLocalDay(toDay)
	for cur.Before(target) {
		cur = cur.AddDate(0, 0, 1)
		days++
	}
	return days
}

type timeBucket struct {
	start   time.Time
	end     time.Time
	label   string
	tipHead string
	success int
	failed  int
	killed  int
	running int
}

func buildExecutionChart(spec dashboardRangeSpec, points []db.RunStatusPoint) executionChartView {
	const (
		svgW       = 880
		svgH       = 236
		plotLeft   = 44
		plotRight  = 864
		plotTop    = 16
		plotBottom = 202
	)
	plotW := float64(plotRight - plotLeft)
	plotH := float64(plotBottom - plotTop)

	rawBuckets := makeTimeBuckets(spec)
	loc := spec.Start.Location()

	var total, success, failed, killed, running int
	for _, pt := range points {
		ts := pt.CreatedAt.In(loc)
		if ts.Before(spec.Start) || !ts.Before(spec.End) {
			continue
		}
		idx := findBucketIndex(rawBuckets, ts)
		if idx < 0 {
			continue
		}
		total++
		switch pt.Status {
		case db.StatusSuccess:
			rawBuckets[idx].success++
			success++
		case db.StatusFailed:
			rawBuckets[idx].failed++
			failed++
		case db.StatusKilled:
			rawBuckets[idx].killed++
			killed++
		case db.StatusRunning:
			rawBuckets[idx].running++
			running++
		}
	}

	maxBucket := 0
	for _, b := range rawBuckets {
		bTotal := b.success + b.failed + b.killed + b.running
		if bTotal > maxBucket {
			maxBucket = bTotal
		}
	}

	yMax := niceChartMax(maxBucket)
	gridLines := make([]chartGridLine, 0, 5)
	for step := 0; step <= 4; step++ {
		val := (yMax * step) / 4
		y := plotBottom - int(math.Round(plotH*float64(step)/4.0))
		gridLines = append(gridLines, chartGridLine{
			Y:      y,
			LabelY: y + 4,
			Value:  val,
		})
	}

	n := len(rawBuckets)
	slotW := plotW / float64(max(1, n))
	barW := math.Min(42.0, math.Max(4.0, slotW*0.64))
	labelEvery := labelStride(n, spec.Hourly)

	buckets := make([]chartBucketView, 0, n)
	for i, b := range rawBuckets {
		slotLeft := float64(plotLeft) + float64(i)*slotW
		barX := slotLeft + (slotW-barW)/2.0
		bTotal := b.success + b.failed + b.killed + b.running

		var segs []chartSegment
		curTop := float64(plotBottom)
		counts := []struct {
			cnt int
			cls string
		}{
			{b.success, "success"},
			{b.failed, "failed"},
			{b.killed, "killed"},
			{b.running, "running"},
		}
		for _, part := range counts {
			if part.cnt <= 0 {
				continue
			}
			h := plotH * float64(part.cnt) / float64(yMax)
			if h < 2.0 {
				h = 2.0
			}
			segY := math.Max(float64(plotTop), curTop-h)
			segH := curTop - segY
			segs = append(segs, chartSegment{
				X:      fmt.Sprintf("%.1f", barX),
				Y:      fmt.Sprintf("%.1f", segY),
				Width:  fmt.Sprintf("%.1f", barW),
				Height: fmt.Sprintf("%.1f", segH),
				Class:  part.cls,
			})
			curTop = segY
		}

		tip := fmt.Sprintf("%s · total: %d (success: %d, failed: %d", b.tipHead, bTotal, b.success, b.failed)
		if b.killed > 0 {
			tip += fmt.Sprintf(", killed: %d", b.killed)
		}
		if b.running > 0 {
			tip += fmt.Sprintf(", running: %d", b.running)
		}
		tip += ")"

		showLabel := i == 0 || i == n-1 || i%labelEvery == 0
		if showLabel && i != n-1 && n-1-i < max(1, labelEvery/2) {
			showLabel = false
		}

		buckets = append(buckets, chartBucketView{
			Label:     b.label,
			ShowLabel: showLabel,
			LabelX:    fmt.Sprintf("%.1f", slotLeft+slotW/2.0),
			Tooltip:   tip,
			HitX:      fmt.Sprintf("%.1f", slotLeft),
			HitWidth:  fmt.Sprintf("%.1f", slotW),
			Success:   b.success,
			Failed:    b.failed,
			Killed:    b.killed,
			Running:   b.running,
			Total:     bTotal,
			Segments:  segs,
		})
	}

	rate := "—"
	if finished := success + failed; finished > 0 {
		rate = fmt.Sprintf("%.0f%%", float64(success)*100.0/float64(finished))
	}

	return executionChartView{
		Range:       spec.Range,
		FromInput:   spec.FromInput,
		ToInput:     spec.ToInput,
		PeriodLabel: spec.PeriodLabel,
		FilterErr:   spec.FilterErr,
		HasData:     total > 0,
		Total:       total,
		Success:     success,
		Failed:      failed,
		Killed:      killed,
		Running:     running,
		SuccessRate: rate,
		Width:       svgW,
		Height:      svgH,
		PlotLeft:    plotLeft,
		PlotTop:     plotTop,
		PlotRight:   plotRight,
		PlotBottom:  plotBottom,
		GridLines:   gridLines,
		Buckets:     buckets,
	}
}

func makeTimeBuckets(spec dashboardRangeSpec) []timeBucket {
	var out []timeBucket
	if spec.Hourly {
		for cur := spec.Start; cur.Before(spec.End); cur = cur.Add(time.Hour) {
			next := cur.Add(time.Hour)
			out = append(out, timeBucket{
				start:   cur,
				end:     next,
				label:   cur.Format("15:04"),
				tipHead: cur.Format("2006-01-02 15:04") + "–" + next.Format("15:04"),
			})
		}
		return out
	}

	step := max(1, spec.StepDays)
	for cur := spec.Start; cur.Before(spec.End); {
		next := cur.AddDate(0, 0, step)
		if next.After(spec.End) {
			next = spec.End
		}
		lastDay := next.AddDate(0, 0, -1)
		tipHead := cur.Format("2006-01-02")
		if lastDay.After(cur) {
			tipHead = cur.Format("2006-01-02") + " – " + lastDay.Format("2006-01-02")
		}
		out = append(out, timeBucket{
			start:   cur,
			end:     next,
			label:   cur.Format("Jan 02"),
			tipHead: tipHead,
		})
		cur = next
	}
	return out
}

func findBucketIndex(buckets []timeBucket, ts time.Time) int {
	lo, hi := 0, len(buckets)-1
	for lo <= hi {
		mid := lo + (hi-lo)/2
		b := buckets[mid]
		if ts.Before(b.start) {
			hi = mid - 1
		} else if !ts.Before(b.end) {
			lo = mid + 1
		} else {
			return mid
		}
	}
	return -1
}

func niceChartMax(maxCount int) int {
	if maxCount <= 4 {
		return 4
	}
	// Choose a clean multiple of 4 so all 25% grid ticks are exact integers.
	perStep := float64(maxCount) / 4.0
	pow := math.Pow(10, math.Floor(math.Log10(perStep)))
	frac := perStep / pow
	niceStep := 1.0
	switch {
	case frac <= 1:
		niceStep = 1
	case frac <= 2:
		niceStep = 2
	case frac <= 2.5:
		niceStep = 2.5
	case frac <= 5:
		niceStep = 5
	default:
		niceStep = 10
	}
	res := int(math.Ceil(niceStep*pow)) * 4
	if res < maxCount {
		return ((maxCount + 3) / 4) * 4
	}
	return res
}

func labelStride(n int, hourly bool) int {
	if hourly {
		if n <= 12 {
			return 1
		}
		return 3
	}
	switch {
	case n <= 10:
		return 1
	case n <= 20:
		return 2
	case n <= 35:
		return 5
	default:
		return max(1, (n+6)/7)
	}
}
