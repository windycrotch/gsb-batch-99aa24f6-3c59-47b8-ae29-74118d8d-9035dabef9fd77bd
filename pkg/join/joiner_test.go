package join

import (
	"sync"
	"testing"
	"time"
)

func testPlan() Plan {
	return Plan{
		Name:        "test",
		OutputTopic: "out",
		OutputKey:   "user_id",
		Clauses: []Clause{{
			ID:         "events|users",
			LeftTopic:  "events",
			RightTopic: "users",
			LeftKeys:   []string{"user_id"},
			RightKeys:  []string{"user_id"},
		}},
		Require: []string{"user_id", "name"},
		Window:  time.Hour,
	}
}

func TestJoinerBasicJoinBothOrders(t *testing.T) {
	// Dimension (right) arrives first.
	j := NewJoiner(testPlan())
	prof := Event{
		Topic: "users", Partition: 0, Offset: 1, Time: time.Unix(1000, 0),
		Data: map[string]any{"user_id": "u1", "name": "Alice", "plan": "pro"},
	}
	if res, ent := j.Apply(prof); len(res) != 0 || len(ent) != 1 {
		t.Fatalf("profile-only apply: results=%d entries=%d", len(res), len(ent))
	}
	ev := Event{
		Topic: "events", Partition: 0, Offset: 2, Time: time.Unix(1000+30, 0),
		Data: map[string]any{"user_id": "u1", "event_type": "click"},
	}
	res, ent := j.Apply(ev)
	if len(ent) != 1 {
		t.Fatalf("event entries=%d want 1", len(ent))
	}
	if len(res) != 1 {
		t.Fatalf("expected 1 join result, got %d", len(res))
	}
	r := res[0]
	if r.ID != "rj:events|users:events/0/2::users/0/1" {
		t.Fatalf("unexpected deterministic id: %s", r.ID)
	}
	if r.Key != "u1" || r.Topic != "out" {
		t.Fatalf("bad result routing: topic=%s key=%s", r.Topic, r.Key)
	}
	if r.Data["name"] != "Alice" || r.Data["event_type"] != "click" || r.Data["plan"] != "pro" {
		t.Fatalf("merged data wrong: %#v", r.Data)
	}

	// Reverse order on a fresh joiner: event first, profile second.
	j2 := NewJoiner(testPlan())
	e2 := Event{
		Topic: "events", Partition: 0, Offset: 10, Time: time.Unix(2000, 0),
		Data: map[string]any{"user_id": "u2", "event_type": "buy"},
	}
	if res, _ := j2.Apply(e2); len(res) != 0 {
		t.Fatalf("event-first should not join yet, got %d", len(res))
	}
	p2 := Event{
		Topic: "users", Partition: 0, Offset: 11, Time: time.Unix(2000+10, 0),
		Data: map[string]any{"user_id": "u2", "name": "Bob"},
	}
	res, _ = j2.Apply(p2)
	if len(res) != 1 {
		t.Fatalf("profile-after-event expected 1 result, got %d", len(res))
	}
	if res[0].Left.Offset != 10 || res[0].Right.Offset != 11 {
		t.Fatalf("coords not assigned by side: %+v %+v", res[0].Left, res[0].Right)
	}
}

func TestJoinerDuplicateCoordinateProducesNothing(t *testing.T) {
	j := NewJoiner(testPlan())
	p := Event{Topic: "users", Partition: 0, Offset: 5, Data: map[string]any{"user_id": "u", "name": "N"}}
	e := Event{Topic: "events", Partition: 0, Offset: 6, Data: map[string]any{"user_id": "u"}}
	j.Apply(p)
	r1, _ := j.Apply(e)
	if len(r1) != 1 {
		t.Fatalf("first event join = %d results", len(r1))
	}
	// Same coordinate redelivered (same topic/partition/offset) with the same
	// or different payload: must be ignored entirely.
	r2, ent2 := j.Apply(e)
	if len(r2) != 0 || len(ent2) != 0 {
		t.Fatalf("duplicate event produced results=%d entries=%d", len(r2), len(ent2))
	}
	r3, _ := j.Apply(p)
	if len(r3) != 0 {
		t.Fatalf("duplicate profile produced %d results", len(r3))
	}
	st := j.Stats()
	if st.SeenCoords != 2 {
		t.Fatalf("seen coords = %d want 2", st.SeenCoords)
	}
}

func TestJoinerCoordinatesArePartitionScopedForDedup(t *testing.T) {
	// The join itself is by user key and therefore spans partitions (equal
	// keys may live in different partitions when topic partition counts
	// differ). What partition scopes is the delivery coordinate used for
	// deduplication: the same offset number on different partitions is a
	// different record and must be processed.
	j := NewJoiner(testPlan())
	mk := func(part int, off int64, topic, uid string) Event {
		return Event{Topic: topic, Partition: part, Offset: off, Data: map[string]any{"user_id": uid, "name": "N"}}
	}
	j.Apply(mk(0, 1, "users", "u0"))
	res, _ := j.Apply(mk(0, 2, "events", "u0"))
	if len(res) != 1 {
		t.Fatalf("partition 0 same-key pair: %d", len(res))
	}
	j.Apply(mk(1, 1, "users", "u1"))
	res, _ = j.Apply(mk(1, 2, "events", "u1"))
	if len(res) != 1 {
		t.Fatalf("partition 1 distinct-key pair: %d", len(res))
	}
	st := j.Stats()
	if st.SeenCoords != 4 {
		t.Fatalf("seen coords=%d want 4", st.SeenCoords)
	}
	// Exact-coordinate redelivery (same topic/partition/offset) is suppressed
	// even though the offset number was already seen in another partition.
	res, _ = j.Apply(mk(1, 2, "events", "u1"))
	if len(res) != 0 {
		t.Fatalf("exact coordinate redelivery produced %d results", len(res))
	}
}

func TestJoinerEmissionRequireGate(t *testing.T) {
	plan := testPlan()
	plan.Require = []string{"user_id", "plan"} // plan only exists on profile
	j := NewJoiner(plan)
	// Profile lacks plan -> pair must not emit, but state is retained.
	j.Apply(Event{Topic: "users", Partition: 0, Offset: 1, Data: map[string]any{"user_id": "u", "name": "A"}})
	res, _ := j.Apply(Event{Topic: "events", Partition: 0, Offset: 2, Data: map[string]any{"user_id": "u"}})
	if len(res) != 0 {
		t.Fatalf("missing required plan should suppress emission, got %d", len(res))
	}
	// A second, complete profile record (new coordinate) matches the event
	// that is still retained -> emission happens for the new pair.
	res, _ = j.Apply(Event{Topic: "users", Partition: 0, Offset: 3, Data: map[string]any{"user_id": "u", "name": "A", "plan": "pro"}})
	// Applying the new profile probes the retained event (offset 2).
	if len(res) != 1 {
		t.Fatalf("complete later profile should join retained event, got %d", len(res))
	}
}

func TestJoinerWindowFilter(t *testing.T) {
	plan := testPlan()
	plan.Window = time.Minute
	j := NewJoiner(plan)
	base := time.Unix(1_000_000, 0)
	j.Apply(Event{Topic: "users", Partition: 0, Offset: 1, Time: base, Data: map[string]any{"user_id": "u", "name": "N"}})

	// Within window.
	res, _ := j.Apply(Event{Topic: "events", Partition: 0, Offset: 2, Time: base.Add(30 * time.Second), Data: map[string]any{"user_id": "u"}})
	if len(res) != 1 {
		t.Fatalf("within window: expected 1, got %d", len(res))
	}
	// Outside window (2h later) with a fresh event coordinate.
	res, _ = j.Apply(Event{Topic: "events", Partition: 0, Offset: 3, Time: base.Add(2 * time.Hour), Data: map[string]any{"user_id": "u"}})
	if len(res) != 0 {
		t.Fatalf("outside window: expected 0, got %d", len(res))
	}
	// Zero timestamp on either side disables the filter for that pair.
	j2 := NewJoiner(plan)
	j2.Apply(Event{Topic: "users", Partition: 0, Offset: 1, Time: time.Time{}, Data: map[string]any{"user_id": "v", "name": "N"}})
	res, _ = j2.Apply(Event{Topic: "events", Partition: 0, Offset: 2, Time: base.Add(99 * time.Hour), Data: map[string]any{"user_id": "v"}})
	if len(res) != 1 {
		t.Fatalf("zero event time should not filter, got %d", len(res))
	}
}

func TestJoinerMultipleCounterpartsEachPairEmittedOnce(t *testing.T) {
	j := NewJoiner(testPlan())
	// One user profile... here the RIGHT side has two profile versions.
	j.Apply(Event{Topic: "users", Partition: 0, Offset: 1, Data: map[string]any{"user_id": "u", "name": "A1"}})
	j.Apply(Event{Topic: "users", Partition: 0, Offset: 2, Data: map[string]any{"user_id": "u", "name": "A2"}})
	// One event matches both retained profiles -> 2 deterministic results.
	res, _ := j.Apply(Event{Topic: "events", Partition: 0, Offset: 3, Data: map[string]any{"user_id": "u"}})
	if len(res) != 2 {
		t.Fatalf("expected 2 pairs (event x 2 profiles), got %d", len(res))
	}
	ids := map[string]bool{}
	for _, r := range res {
		if ids[r.ID] {
			t.Fatalf("duplicate result id %s", r.ID)
		}
		ids[r.ID] = true
	}
	// Re-applying the event coordinate changes nothing.
	res2, _ := j.Apply(Event{Topic: "events", Partition: 0, Offset: 3, Data: map[string]any{"user_id": "u"}})
	if len(res2) != 0 {
		t.Fatalf("replayed event produced %d results", len(res2))
	}
}

func TestJoinerConcurrent(t *testing.T) {
	j := NewJoiner(testPlan())
	var wg sync.WaitGroup
	// Concurrent profiles and events for distinct users across goroutines.
	for g := 0; g < 8; g++ {
		wg.Add(2)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				uid := "u" + itoaTest(g*1000+i)
				j.Apply(Event{Topic: "users", Partition: 0, Offset: int64(g*10000 + i), Data: map[string]any{"user_id": uid, "name": "N"}})
			}
		}(g)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				uid := "u" + itoaTest(g*1000+i)
				j.Apply(Event{Topic: "events", Partition: 0, Offset: int64(g*10000 + 5000 + i), Data: map[string]any{"user_id": uid}})
			}
		}(g)
	}
	wg.Wait()
	st := j.Stats()
	if st.SeenCoords != 3200 {
		t.Fatalf("seen coords=%d want 3200", st.SeenCoords)
	}
	if st.LeftEntries+st.RightEntries != 3200 {
		t.Fatalf("entries=%d want 3200", st.LeftEntries+st.RightEntries)
	}
}

func itoaTest(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
