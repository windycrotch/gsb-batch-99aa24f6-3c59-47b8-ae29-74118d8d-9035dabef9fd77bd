package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"naparnikadmin/internal/config"
	"naparnikadmin/internal/naparnik"
	"naparnikadmin/internal/store"
)

func TestRecoverAcceptedTurnAfterSSEEnds(t *testing.T) {
	for _, test := range []struct {
		name, role string
		appendUser bool
		ignored    bool
	}{
		{"retry user message", RoleUser, false, false},
		{"retry tool result", RoleTool, false, false},
		{"continue with new message", RoleUser, true, false},
		{"continue after ignored tool result", RoleTool, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			role := test.role
			var posts, creates, reads atomic.Int64
			firstCall := naparnik.NewToolCall("tool-a", WireName("lookup"), "{}")
			firstReply := naparnik.AssistantContent{ToolCalls: []naparnik.ToolCall{firstCall}}
			result := naparnik.ToolResult{ToolCallID: firstCall.ID, Status: "ok", Content: "value"}
			accepted := "accepted-user"
			if role == RoleTool {
				accepted = "accepted-tool"
			}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/conversations":
					creates.Add(1)
					fmt.Fprint(w, `{"uuid":"dialog"}`)
				case "/conversations/dialog/messages":
					count := posts.Add(1)
					w.Header().Set("Content-Type", "text/event-stream")
					if role == RoleTool && count == 1 {
						testSSE(t, w, naparnik.Packet{UUID: "tool-branch", Role: RoleAssistant, Finished: true, Content: &firstReply})
						return
					}
					followUpPost := int64(2)
					if role == RoleTool {
						followUpPost++
					}
					if test.appendUser && count == followUpPost {
						var request naparnik.MessageRequest
						if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.ParentUUID == nil ||
							*request.ParentUUID != "saved-reply" || request.Content != "follow up" {
							t.Errorf("expected only the new message after the recovered parent: %+v, %v", request, err)
						}
						testSSE(t, w, naparnik.Packet{UUID: "final", Role: RoleAssistant, Finished: true,
							Content: &naparnik.AssistantContent{Content: "follow-up answer"}})
						return
					}
					testSSE(t, w, naparnik.Packet{UUID: accepted, Role: role, Finished: true})
				case "/conversations/dialog":
					var content any = "question"
					if role == RoleTool {
						saved := result
						if test.ignored {
							saved.Status = "ignored"
						}
						content = saved
					}
					messages := []map[string]any{{"uuid": accepted, "role": role, "content": content}}
					if reads.Add(1) > 1 {
						messages = append(messages, map[string]any{
							"uuid": "saved-reply", "parent_uuid": accepted,
							"role": RoleAssistant, "content": map[string]string{"content": "recovered answer"},
						})
					}
					json.NewEncoder(w).Encode(map[string]any{"messages": messages})
				case "/conversations/dialog/context_tokens":
					fmt.Fprint(w, "{}")
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(upstream.Close)
			engine, in := recoveryFixture(t, upstream.URL)
			if role == RoleTool {
				reply, err := engine.Execute(context.Background(), in)
				if err != nil || len(reply.ToolCalls()) != 1 {
					t.Fatalf("initial tool call: %v, %v", reply, err)
				}
				in.Turns = append(in.Turns, Turn{Role: RoleAssistant, Calls: reply.ToolCalls()},
					Turn{Role: RoleTool, Results: []naparnik.ToolResult{result}})
			}
			if _, err := engine.Execute(context.Background(), in); err == nil {
				t.Fatal("interrupted stream unexpectedly succeeded")
			}
			before := posts.Load()
			// A fresh engine must recover from SQLite after a service restart.
			engine = New(engine.client, engine.store, engine.cfg)
			if _, err := engine.Execute(context.Background(), in); err == nil || FromError(err).Code != "recovery_pending" {
				t.Fatalf("unfinished accepted turn must not be resent: %v", err)
			}
			var delivered string
			in.OnText = func(text string) { delivered += text }
			want := "recovered answer"
			wantPosts := before
			if test.appendUser {
				in.Turns = append(in.Turns, Turn{Role: RoleUser, Text: "follow up"})
				want, wantPosts = "follow-up answer", before+1
			}
			reply, err := engine.Execute(context.Background(), in)
			if err != nil || reply.Text() != want || delivered != reply.Text() {
				t.Fatalf("recovered reply: %v, %v, stream=%q", reply, err, delivered)
			}
			if posts.Load() != wantPosts || creates.Load() != 1 {
				t.Fatalf("accepted turn was resent: posts %d -> %d, creates %d", before, posts.Load(), creates.Load())
			}
		})
	}
}

func TestDSHUnidentifiedForkWhileMainTurnIsPending(t *testing.T) {
	t.Run("side completes", func(t *testing.T) { testDSHUnidentifiedFork(t, false) })
	t.Run("side retry after main recovers", func(t *testing.T) { testDSHUnidentifiedFork(t, true) })
}

func testDSHUnidentifiedFork(t *testing.T, interruptSide bool) {
	t.Helper()
	var mainPosts, sidePosts, creates atomic.Int64
	var answerReady atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/conversations":
			fmt.Fprintf(w, `{"uuid":"dialog-%d"}`, creates.Add(1))
		case r.URL.Path == "/conversations/dialog-1/messages":
			mainPosts.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			testSSE(t, w, naparnik.Packet{UUID: "accepted-main", Role: RoleUser, Finished: true})
		case r.URL.Path == "/conversations/dialog-1":
			messages := []map[string]any{{"uuid": "accepted-main", "role": RoleUser, "content": "question"}}
			if answerReady.Load() {
				messages = append(messages, map[string]any{
					"uuid": "main-answer", "parent_uuid": "accepted-main", "role": RoleAssistant,
					"content": map[string]string{"content": "main recovered"},
				})
			}
			json.NewEncoder(w).Encode(map[string]any{"messages": messages})
		case r.URL.Path == "/conversations/dialog-2/messages":
			w.Header().Set("Content-Type", "text/event-stream")
			var request naparnik.MessageRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("side message: %v", err)
				return
			}
			if request.Content != "side question" {
				testSSE(t, w, naparnik.Packet{UUID: "side-seed", Role: RoleUser, Finished: true})
				return
			}
			sidePosts.Add(1)
			if interruptSide {
				testSSE(t, w, naparnik.Packet{UUID: "accepted-side", Role: RoleUser, Finished: true})
				return
			}
			testSSE(t, w, naparnik.Packet{UUID: "side-answer", Role: RoleAssistant, Finished: true,
				Content: &naparnik.AssistantContent{Content: "side answer"}})
		case r.URL.Path == "/conversations/dialog-2":
			fmt.Fprint(w, `{"messages":[{"uuid":"accepted-side","role":"user","content":"side question"},{"uuid":"side-answer","parent_uuid":"accepted-side","role":"assistant","content":{"content":"side answer"}}]}`)
		case strings.HasSuffix(r.URL.Path, "/context_tokens"):
			fmt.Fprint(w, "{}")
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)
	engine, main := recoveryFixture(t, upstream.URL)
	main.SessionID = ""
	r := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	r.Header.Set("User-Agent", "deepseek-harness/0.2.3 (+https://github.com/deepseek-ai/deepseek-harness)")
	main.ApplyDSHIdentity(r)
	if _, err := engine.Execute(t.Context(), main); err == nil {
		t.Fatal("expected interrupted main stream")
	}
	if _, err := engine.Execute(t.Context(), main); err == nil || FromError(err).Code != "recovery_pending" {
		t.Fatalf("main retry before answer: %v", err)
	}
	side := main
	side.Turns = append([]Turn(nil), main.Turns...)
	side.Turns = append(side.Turns, Turn{Role: RoleUser, Text: "side context"}, Turn{Role: RoleUser, Text: "side question"})
	reply, err := engine.Execute(t.Context(), side)
	if interruptSide {
		if err == nil || sidePosts.Load() != 1 {
			t.Fatalf("expected an accepted but interrupted side question: %v, %v", reply, err)
		}
	} else if err != nil || reply.Text() != "side answer" {
		t.Fatalf("side question: %v, %v", reply, err)
	}
	answerReady.Store(true)
	reply, err = engine.Execute(t.Context(), main)
	if err != nil || reply.Text() != "main recovered" {
		t.Fatalf("main recovery: %v, %v", reply, err)
	}
	if interruptSide {
		engine = New(engine.client, engine.store, engine.cfg)
		reply, err = engine.Execute(t.Context(), side)
		if err != nil || reply.Text() != "side answer" {
			t.Fatalf("side recovery after main: %v, %v", reply, err)
		}
	}
	if mainPosts.Load() != 1 || sidePosts.Load() != 1 || creates.Load() != 2 {
		t.Fatalf("main posts = %d, side posts = %d, conversations = %d", mainPosts.Load(), sidePosts.Load(), creates.Load())
	}
}

func TestParallelToolResultsKeepOriginalBranchWhenReordered(t *testing.T) {
	var posts atomic.Int64
	calls := []naparnik.ToolCall{
		naparnik.NewToolCall("tool-b", WireName("lookup"), `{"n":2}`),
		naparnik.NewToolCall("tool-a", WireName("lookup"), `{"n":1}`),
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/conversations":
			fmt.Fprint(w, `{"uuid":"dialog"}`)
		case "/conversations/dialog/messages":
			w.Header().Set("Content-Type", "text/event-stream")
			if posts.Add(1) == 1 {
				testSSE(t, w, naparnik.Packet{UUID: "tool-branch", Role: RoleAssistant, Finished: true,
					Content: &naparnik.AssistantContent{ToolCalls: calls}})
				return
			}
			var request struct {
				Parent string                `json:"parent_uuid"`
				Role   string                `json:"role"`
				Items  []naparnik.ToolResult `json:"content"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("expected structured results, got %v", err)
				http.Error(w, "expected tool results", http.StatusBadRequest)
				return
			}
			if request.Parent != "tool-branch" || request.Role != "tool" || len(request.Items) != 2 ||
				request.Items[0].ToolCallID != "tool-a" || request.Items[0].Content != "result-a" ||
				request.Items[1].ToolCallID != "tool-b" || request.Items[1].Content != "result-b" {
				t.Errorf("wrong branch or mismatched results: %+v", request)
			}
			testSSE(t, w, naparnik.Packet{UUID: "done", Role: RoleAssistant, Finished: true,
				Content: &naparnik.AssistantContent{Content: "both results received"}})
		case "/conversations/dialog/context_tokens":
			fmt.Fprint(w, "{}")
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)
	engine, in := recoveryFixture(t, upstream.URL)
	reply, err := engine.Execute(context.Background(), in)
	if err != nil || len(reply.ToolCalls()) != 2 {
		t.Fatalf("initial tool calls: %v, %v", reply, err)
	}
	got := reply.ToolCalls()
	in.Turns = append(in.Turns, Turn{Role: RoleAssistant, Calls: []naparnik.ToolCall{got[1], got[0]}},
		Turn{Role: RoleTool, Results: []naparnik.ToolResult{{ToolCallID: "tool-a", Status: "ok", Content: "result-a"}}},
		Turn{Role: RoleTool, Results: []naparnik.ToolResult{{ToolCallID: "tool-b", Status: "ok", Content: "result-b"}}})
	reply, err = engine.Execute(context.Background(), in)
	if err != nil || reply.Text() != "both results received" || posts.Load() != 2 {
		t.Fatalf("parallel results: %v, %v, posts=%d", reply, err, posts.Load())
	}
}

func testSSE(t *testing.T, w http.ResponseWriter, p naparnik.Packet) {
	t.Helper()
	b, err := json.Marshal(map[string]any{
		"uuid": p.UUID, "role": p.Role, "finished": p.Finished, "content": p.Content,
	})
	if err != nil {
		t.Error(err)
		return
	}
	fmt.Fprintf(w, "data: %s\n\n", b)
}

func recoveryFixture(t *testing.T, base string) (*Engine, Input) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "recovery.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	keyID, err := st.CreateKey(ctx, "test", "test", []byte("fixture"))
	if err != nil {
		t.Fatal(err)
	}
	tokenID, err := st.CreateToken(ctx, store.Token{KeyID: keyID, Name: "test"}, "hash", "")
	if err != nil {
		t.Fatal(err)
	}
	return New(naparnik.New(base, time.Second), st, config.Default()), Input{
		Token: store.Token{ID: tokenID}, Key: "fixture", Protocol: "openai", SessionID: "test",
		Turns: []Turn{{Role: RoleUser, Text: "question"}}, Tools: []Tool{{Name: "lookup"}},
	}
}
