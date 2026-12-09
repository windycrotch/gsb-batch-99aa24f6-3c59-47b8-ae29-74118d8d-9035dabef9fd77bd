package ui

import (
	"net/http"
	"sort"
	"time"

	"freud/internal/cron"
	"freud/internal/db"
	"freud/internal/workflow"
)

type upcomingScheduleView struct {
	Name             string
	FileName         string
	Cron             string
	NextRunAt        time.Time
	NextRunFormatted string
	StartsIn         string
}

type dashboardViewData struct {
	basePageData
	Stats       db.RunStats
	SuccessRate string
	FlowCount   int
	Chart       executionChartView
	Upcoming    []upcomingScheduleView
	RecentRuns  []runRowView
}

func (s *Server) buildDashboardData(r *http.Request) (dashboardViewData, error) {
	ctx := r.Context()
	now := time.Now()
	globalStats, err := s.store.GetRunStats(ctx)
	if err != nil {
		return dashboardViewData{}, err
	}

	rangeSpec := resolveDashboardRange(r, now)
	chartPoints, err := s.store.ListRunStatusPointsInRange(ctx, rangeSpec.Start, rangeSpec.End)
	if err != nil {
		return dashboardViewData{}, err
	}
	chart := buildExecutionChart(rangeSpec, chartPoints)
	filteredStats := db.RunStats{
		Total:   chart.Total,
		Success: chart.Success,
		Failed:  chart.Failed,
		Running: chart.Running,
		Killed:  chart.Killed,
	}

	entries, err := workflow.LoadDir(s.cfg.FlowsDir)
	if err != nil {
		return dashboardViewData{}, err
	}

	recentRaw, err := s.store.ListRuns(ctx, 8, "")
	if err != nil {
		return dashboardViewData{}, err
	}

	pausedFlows, err := s.store.ListPausedFlows(ctx)
	if err != nil {
		return dashboardViewData{}, err
	}

	var upcoming []upcomingScheduleView
	validFlows := 0
	for _, e := range entries {
		if e.Workflow == nil {
			continue
		}
		validFlows++
		if e.Workflow.Cron == "" || pausedFlows[e.FileName] {
			continue
		}
		sched, err := cron.Parse(e.Workflow.Cron)
		if err != nil {
			continue
		}
		next := sched.Next(now)
		if next.IsZero() {
			continue
		}
		upcoming = append(upcoming, upcomingScheduleView{
			Name:             e.Workflow.Name,
			FileName:         e.FileName,
			Cron:             e.Workflow.Cron,
			NextRunAt:        next,
			NextRunFormatted: next.Format("2006-01-02 15:04"),
			StartsIn:         formatRelativeDuration(next.Sub(now)),
		})
	}

	sort.Slice(upcoming, func(i, j int) bool {
		return upcoming[i].NextRunAt.Before(upcoming[j].NextRunAt)
	})

	return dashboardViewData{
		basePageData: s.newBaseData(r, "Dashboard", "dashboard", globalStats.Running),
		Stats:        filteredStats,
		SuccessRate:  chart.SuccessRate,
		FlowCount:    validFlows,
		Chart:        chart,
		Upcoming:     upcoming,
		RecentRuns:   toRunRowViews(recentRaw, now),
	}, nil
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	data, err := s.buildDashboardData(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPage(w, "dashboard", data)
}

func (s *Server) handleDashboardPartial(w http.ResponseWriter, r *http.Request) {
	data, err := s.buildDashboardData(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.renderPartial(w, "dashboard_content", data)
}
