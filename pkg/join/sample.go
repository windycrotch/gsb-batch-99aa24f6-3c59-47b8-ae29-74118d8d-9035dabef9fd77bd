package join

import (
	"fmt"
	"time"
)

// Sample constants describe the canonical two-topic user-key window join used
// by the offline acceptance harness and the 50k-event stress test.
const (
	SampleEventsTopic   = "user_events"
	SampleProfilesTopic = "user_profiles"
	SampleOutputTopic   = "user_enriched"
	SampleJoinClauseID  = SampleEventsTopic + "|" + SampleProfilesTopic
	SampleWindow        = 2 * time.Hour
)

// SampleConfig tunes the generated workload.
type SampleConfig struct {
	Users          int       // distinct user ids
	EventsPerUser  int       // events generated per user (total events = Users*EventsPerUser)
	ProfileRatio   float64   // fraction of users that have a profile (drives hit rate)
	Seed           uint64    // deterministic LCG seed
	BaseTime       time.Time // event-time anchor
	WithDuplicates bool      // duplicate a random-ish fixed set of coords? (handled by tests)
}

// DefaultSampleConfig is the acceptance stress shape: 10k users * 5 events =
// 50k events, ~50% of users profiled -> ~25k joined results (50% hit).
func DefaultSampleConfig() SampleConfig {
	return SampleConfig{
		Users:         10_000,
		EventsPerUser: 5,
		ProfileRatio:  0.5,
		Seed:          0x5EED_1234,
		BaseTime:      time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
	}
}

// Dataset is the generated two-topic workload with the expected join count.
type Dataset struct {
	Plan            Plan
	Profiles        []Event // topic user_profiles, partition 0
	Events          []Event // topic user_events, partition 0
	ProfiledUsers   map[string]bool
	ExpectedResults int
	Config          SampleConfig
}

// SamplePlan returns the canonical join Plan for the sample workload.
func SamplePlan() Plan {
	return Plan{
		Name:        "user_join_local",
		OutputTopic: SampleOutputTopic,
		OutputKey:   "user_id",
		Clauses: []Clause{{
			ID:         SampleJoinClauseID,
			LeftTopic:  SampleEventsTopic,
			RightTopic: SampleProfilesTopic,
			LeftKeys:   []string{"user_id"},
			RightKeys:  []string{"user_id"},
		}},
		Require: []string{"user_id", "plan"},
		Window:  SampleWindow,
	}
}

// lcg is a tiny deterministic linear-congruential generator (Numerical
// Recipes constants) so every run produces the same workload without
// depending on math/rand global state.
type lcg struct{ state uint64 }

func (g *lcg) next() uint64 {
	g.state = g.state*6364136223846793005 + 1442695040888963407
	return g.state >> 33
}

func (g *lcg) float64() float64 { return float64(g.next()%1_000_000) / 1_000_000 }

func userID(i int) string { return fmt.Sprintf("u%05d", i) }

// NewSampleDataset generates the deterministic dataset. Offsets are assigned
// per topic starting at 0 in generation order.
func NewSampleDataset(cfg SampleConfig) *Dataset {
	if cfg.Users <= 0 {
		cfg.Users = 10_000
	}
	if cfg.EventsPerUser <= 0 {
		cfg.EventsPerUser = 5
	}
	if cfg.ProfileRatio <= 0 || cfg.ProfileRatio > 1 {
		cfg.ProfileRatio = 0.5
	}
	if cfg.BaseTime.IsZero() {
		cfg.BaseTime = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	}
	rng := &lcg{state: cfg.Seed}

	ds := &Dataset{
		Plan:          SamplePlan(),
		ProfiledUsers: make(map[string]bool),
		Config:        cfg,
	}

	// Decide profiled users deterministically. Profile ratio ~= hit rate
	// because every event of a profiled user matches exactly one profile.
	for i := 0; i < cfg.Users; i++ {
		uid := userID(i)
		if rng.float64() < cfg.ProfileRatio {
			ds.ProfiledUsers[uid] = true
			// Spread user anchors across the 2h window so every pair stays
			// inside the window while timestamps remain realistic.
			userBase := cfg.BaseTime.Add(time.Duration(i%7200) * time.Second)
			plan := []string{"free", "pro", "enterprise"}[i%3]
			profile := Event{
				Topic:     SampleProfilesTopic,
				Partition: 0,
				Offset:    int64(len(ds.Profiles)),
				Key:       uid,
				Time:      userBase,
				Data: map[string]any{
					"user_id":     uid,
					"email":       uid + "@example.com",
					"first_name":  "User",
					"last_name":   fmt.Sprintf("%05d", i),
					"plan":        plan,
					"signup_date": "2026-01-01",
					"country":     []string{"BR", "US", "PT"}[i%3],
				},
			}
			ds.Profiles = append(ds.Profiles, profile)
		}
	}

	eventTypes := []string{"page_view", "click", "purchase", "search", "add_cart"}
	for i := 0; i < cfg.Users; i++ {
		uid := userID(i)
		userBase := cfg.BaseTime.Add(time.Duration(i%7200) * time.Second)
		for j := 0; j < cfg.EventsPerUser; j++ {
			ev := Event{
				Topic:     SampleEventsTopic,
				Partition: 0,
				Offset:    int64(len(ds.Events)),
				Key:       uid,
				Time:      userBase.Add(time.Duration(j) * time.Second),
				Data: map[string]any{
					"event_id":   fmt.Sprintf("evt-%05d-%d", i, j),
					"user_id":    uid,
					"event_type": eventTypes[(i+j)%len(eventTypes)],
					"event_time": userBase.Add(time.Duration(j) * time.Second).Format(time.RFC3339),
					"session_id": fmt.Sprintf("sess-%05d", i),
					"page_url":   fmt.Sprintf("/page/%d", (i+j)%97),
				},
			}
			ds.Events = append(ds.Events, ev)
			if ds.ProfiledUsers[uid] {
				ds.ExpectedResults++
			}
		}
	}
	return ds
}

// ResultIDFor returns the deterministic result ID for a profile/event pair in
// the sample dataset (useful for assertions). Coordinates: profiles are offset
// in Profiles order, events in Events order; callers generally assert via
// counts and the sink rather than constructing IDs directly.
