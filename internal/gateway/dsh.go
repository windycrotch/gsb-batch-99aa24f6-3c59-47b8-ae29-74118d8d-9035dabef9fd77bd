package gateway

import (
	"net/http"
	"strings"
)

// ApplyDSHIdentity uses the session metadata provided by DeepSeek Harness.
func (in *Input) ApplyDSHIdentity(r *http.Request) {
	if id := strings.TrimSpace(r.Header.Get("X-DeepSeek-Harness-Session-Id")); id != "" {
		in.SessionID = id
	}
	if strings.TrimSpace(r.Header.Get("X-DeepSeek-Harness-Session-Type")) == "subagent" {
		in.SessionScope = "dsh:subagent"
		return
	}
	// DSH's pi-ai routes can omit a session ID even for a forked chat.
	in.DetachRecoveryFork = in.SessionID == "" && strings.HasPrefix(r.UserAgent(), "deepseek-harness/")
}
