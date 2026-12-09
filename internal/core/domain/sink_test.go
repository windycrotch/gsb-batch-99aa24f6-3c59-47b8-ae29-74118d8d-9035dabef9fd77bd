package domain

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestSinkStallMarshalUsesSecondsForWaitingFor(t *testing.T) {
	stall := SinkStall{
		Sink:           "meilisearch",
		Since:          time.Now().Add(-90 * time.Second).UTC(),
		WaitingFor:     90*time.Second + 500*time.Millisecond,
		Attempts:       7,
		PendingBatches: 4,
		Error:          "connection refused",
	}

	raw, err := json.Marshal(stall)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	body := string(raw)

	// waiting_for must be seconds (a float), never Go's nanosecond integer.
	if !strings.Contains(body, `"waiting_for":90.5`) {
		t.Errorf("waiting_for must serialize in seconds, got %s", body)
	}
	if strings.Contains(body, "WaitingFor") {
		t.Errorf("the internal duration field must not leak into JSON, got %s", body)
	}
	if !strings.Contains(body, `"pending_batches":4`) {
		t.Errorf("pending_batches missing, got %s", body)
	}
	if !strings.Contains(body, `"sink":"meilisearch"`) {
		t.Errorf("sink missing, got %s", body)
	}
}

func TestSinkStallMarshalZeroWaiting(t *testing.T) {
	raw, err := json.Marshal(SinkStall{Sink: "x", WaitingFor: 0})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"waiting_for":0`) {
		t.Errorf("zero waiting_for should be 0 seconds, got %s", raw)
	}
}

func TestSinkStallRoundTrip(t *testing.T) {
	want := SinkStall{
		Sink:           "nats",
		Since:          time.Now().Add(-2 * time.Minute).UTC().Truncate(time.Second),
		WaitingFor:     2*time.Minute + 250*time.Millisecond,
		Attempts:       30,
		PendingBatches: 9,
		Error:          "no responders",
	}
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var got SinkStall
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Sink != want.Sink || got.Attempts != want.Attempts ||
		got.PendingBatches != want.PendingBatches || got.Error != want.Error {
		t.Errorf("scalar fields lost in round trip: %+v", got)
	}
	if diff := got.WaitingFor - want.WaitingFor; diff > 5*time.Millisecond || diff < -5*time.Millisecond {
		t.Errorf("WaitingFor round trip = %v, want %v", got.WaitingFor, want.WaitingFor)
	}
}
