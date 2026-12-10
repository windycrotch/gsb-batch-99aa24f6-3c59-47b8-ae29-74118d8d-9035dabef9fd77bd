//go:build integration

// Package agentpg contains integration tests that exercise the full run
// lifecycle (submit -> poll -> cancel -> rescue) against a real PostgreSQL
// database and a local fake Anthropic Batch API service.
package agentpg

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"
)

// fakeBatchRequest is one request captured inside a submitted batch.
type fakeBatchRequest struct {
	CustomID string                 `json:"custom_id"`
	Params   map[string]interface{} `json:"params"`
}

// fakeBatch models a single Anthropic batch object in the fake service.
type fakeBatch struct {
	ID              string
	Status          string // in_progress, canceling, ended
	Requests        []fakeBatchRequest
	CancelInitiated bool
	CreatedAt       time.Time
	EndedAt         *time.Time
	// autoEnd, when true, ends the batch immediately after submission (the
	// poller will see "ended" on its next poll).
	autoEnd bool
	// responseText is the assistant text returned when the batch ends.
	responseText string
	// toolUse, when non-empty, makes the response contain a tool_use block.
	toolUseName string
}

// fakeBatchService is an in-process stand-in for the Anthropic Batch API.
// It records every submission and cancellation so tests can assert on them.
type fakeBatchService struct {
	server *httptest.Server

	mu      sync.Mutex
	batches map[string]*fakeBatch
	counter int
	submits []string // batch IDs in submission order
	cancels []string
	// autoEnd controls whether batches report "ended" on their first status
	// read. Tests that need a stable in-flight batch set this to false.
	autoEnd bool
	// submitHook, if set, runs while holding no lock right after a batch is
	// created, allowing tests to block or modify submission timing.
	submitHook func(customID string)
}

func newFakeBatchService() *fakeBatchService {
	f := &fakeBatchService{
		batches: make(map[string]*fakeBatch),
		autoEnd: true,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/batches", f.handleCreate)
	mux.HandleFunc("/v1/messages/batches/", f.handleBatch)
	f.server = httptest.NewServer(mux)
	return f
}

func (f *fakeBatchService) URL() string { return f.server.URL }

func (f *fakeBatchService) Close() { f.server.Close() }

// setAutoEnd toggles immediate batch completion.
func (f *fakeBatchService) setAutoEnd(v bool) {
	f.mu.Lock()
	f.autoEnd = v
	f.mu.Unlock()
}

func (f *fakeBatchService) handleCreate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload struct {
		Requests []fakeBatchRequest `json:"requests"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Optional hook used to simulate "batch succeeded but local state not yet
	// persisted" cancellation races. Runs without holding the service lock.
	if f.submitHook != nil && len(payload.Requests) > 0 {
		f.submitHook(payload.Requests[0].CustomID)
	}

	f.mu.Lock()
	f.counter++
	id := fmt.Sprintf("msgbatch_fake_%d", f.counter)
	batch := &fakeBatch{
		ID:           id,
		Status:       "in_progress",
		Requests:     payload.Requests,
		CreatedAt:    time.Now(),
		responseText: "fake response",
	}
	f.batches[id] = batch
	f.submits = append(f.submits, id)
	autoEnd := f.autoEnd
	f.mu.Unlock()
	batch.autoEnd = autoEnd

	f.writeBatch(w, batch)
}

func (f *fakeBatchService) handleBatch(w http.ResponseWriter, r *http.Request) {
	// Path shapes:
	//   /v1/messages/batches/{id}            -> GET
	//   /v1/messages/batches/{id}/cancel     -> POST
	//   /v1/messages/batches/{id}/results    -> GET (JSONL)
	path := r.URL.Path
	rest := path[len("/v1/messages/batches/"):]

	var id, action string
	if n := indexByte(rest, '/'); n >= 0 {
		id, action = rest[:n], rest[n+1:]
	} else {
		id = rest
	}

	f.mu.Lock()
	batch, ok := f.batches[id]
	f.mu.Unlock()
	if !ok {
		http.Error(w, "batch not found", http.StatusNotFound)
		return
	}

	switch action {
	case "cancel":
		f.mu.Lock()
		if !batch.CancelInitiated {
			batch.CancelInitiated = true
			batch.Status = "canceling"
			f.cancels = append(f.cancels, id)
		}
		f.mu.Unlock()
		f.writeBatch(w, batch)
	case "results":
		f.writeResults(w, batch)
	default:
		f.writeBatch(w, batch)
	}
}

func (f *fakeBatchService) writeBatch(w http.ResponseWriter, batch *fakeBatch) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if batch.autoEnd && batch.Status == "in_progress" && !batch.CancelInitiated {
		// Deterministic immediate end for simpler tests: batches complete on
		// first status read unless a test explicitly flips autoEnd off.
		ended := time.Now()
		batch.EndedAt = &ended
		batch.Status = "ended"
	}
	if batch.CancelInitiated && batch.Status == "canceling" {
		// Anthropic eventually reports ended once cancellation settles.
		ended := time.Now()
		batch.EndedAt = &ended
		batch.Status = "ended"
	}

	resp := map[string]interface{}{
		"id":                  batch.ID,
		"type":                "message_batch",
		"processing_status":   batch.Status,
		"created_at":          batch.CreatedAt.Format(time.RFC3339),
		"expires_at":          batch.CreatedAt.Add(24 * time.Hour).Format(time.RFC3339),
		"archived_at":         nil,
		"cancel_initiated_at": nil,
		"ended_at":            nil,
		"request_counts": map[string]int{
			"processing": 0,
			"succeeded":  len(batch.Requests),
			"errored":    0,
			"canceled":   0,
			"expired":    0,
		},
	}
	if batch.EndedAt != nil {
		resp["ended_at"] = batch.EndedAt.Format(time.RFC3339)
	}
	if batch.CancelInitiated {
		resp["cancel_initiated_at"] = batch.CreatedAt.Format(time.RFC3339)
		resp["request_counts"] = map[string]int{
			"processing": 0, "succeeded": 0, "errored": 0,
			"canceled": len(batch.Requests), "expired": 0,
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (f *fakeBatchService) writeResults(w http.ResponseWriter, batch *fakeBatch) {
	w.Header().Set("Content-Type", "application/x-jsonlines")
	for _, req := range batch.Requests {
		line := map[string]interface{}{
			"custom_id": req.CustomID,
			"result": map[string]interface{}{
				"type": "succeeded",
				"message": map[string]interface{}{
					"id":    "msg_fake_" + req.CustomID,
					"type":  "message",
					"role":  "assistant",
					"model": "claude-fake",
					"content": []map[string]interface{}{
						{"type": "text", "text": batch.responseText},
					},
					"stop_reason": "end_turn",
					"usage": map[string]int{
						"input_tokens": 1, "output_tokens": 1,
						"cache_creation_input_tokens": 0, "cache_read_input_tokens": 0,
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(line)
	}
}

// Submissions returns the IDs of all submitted batches, in order.
func (f *fakeBatchService) Submissions() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.submits))
	copy(out, f.submits)
	return out
}

// Cancels returns the IDs of all cancelled batches, in order.
func (f *fakeBatchService) Cancels() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.cancels))
	copy(out, f.cancels)
	return out
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}
