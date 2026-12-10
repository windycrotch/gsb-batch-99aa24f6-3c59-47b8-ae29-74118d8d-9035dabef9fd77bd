package main

import (
	"net/http"
	"net/http/httptest"

	"github.com/siqueiraa/KaflowSQL/pkg/join"
)

// healthMux builds the /healthz mux used by the self-test.
func healthMux(rt *join.Runtime) *http.ServeMux {
	mux := http.NewServeMux()
	h := rt.HealthHandler()
	mux.HandleFunc("/healthz", h)
	mux.HandleFunc("/readyz", h)
	return mux
}

func newHealthServer(handler http.Handler) *httptest.Server {
	return httptest.NewServer(handler)
}

func httpGet(url string) int {
	resp, err := http.Get(url)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	return resp.StatusCode
}
