package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/user/pggate/internal/testpg"
)

// runMock starts a mock PostgreSQL backend plus a small control/stats HTTP
// server. Control endpoints:
//
//	GET  /stats   -> JSON counters
//	POST /kill    -> simulate crash (close PG listener and connections)
//	POST /revive  -> re-listen on the same PG address
//	GET  /health  -> 200 while serving (503 while killed)
func runMock(args []string) error {
	fs := flag.NewFlagSet("mock", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:5434", "mock PostgreSQL listen address")
	name := fs.String("name", "replica", "logical backend name")
	ctl := fs.String("ctl", "127.0.0.1:0", "control/stats HTTP address (default random port; printed as CTL=...)")
	delay := fs.Duration("delay", 0, "artificial per-query delay")
	if err := fs.Parse(args); err != nil {
		return err
	}

	srv, err := testpg.New(*name, *addr)
	if err != nil {
		return fmt.Errorf("start mock pg: %w", err)
	}
	srv.QueryDelay = *delay

	mux := http.NewServeMux()
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(srv.Stats())
	})
	mux.HandleFunc("/kill", func(w http.ResponseWriter, r *http.Request) {
		srv.Kill()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("killed\n"))
	})
	mux.HandleFunc("/revive", func(w http.ResponseWriter, r *http.Request) {
		if err := srv.Revive(); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(err.Error()))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("revived\n"))
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if srv.IsDown() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("down\n"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	ctlSrv := &http.Server{Addr: *ctl, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	ctlLn, err := listenTCP(*ctl)
	if err != nil {
		return err
	}
	fmt.Printf("MOCK name=%s pg=%s ctl=http://%s\n", *name, srv.Addr(), ctlLn.Addr().String())
	os.Stdout.Sync()

	go func() { _ = ctlSrv.Serve(ctlLn) }()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	srv.Close()
	_ = ctlSrv.Close()
	return nil
}
