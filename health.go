package main

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"time"
)

const healthAddr = "127.0.0.1:8099"

type healthStatus struct {
	db      *store
	topics  atomic.Int64
	valid   atomic.Bool
	streams atomic.Pointer[[]*atomic.Int64]
}

func (h *healthStatus) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if h.db != nil {
		for i := range h.db.beats {
			if h.db.beats[i].Load() < time.Now().Unix()-60 {
				http.Error(w, "stalled delivery worker", 503)
				return
			}
		}
		if err := h.record(req.Context()); err != nil {
			http.Error(w, "database unavailable", 503)
			return
		}
	}
	streams := h.streams.Load()
	if !h.valid.Load() || streams == nil || len(*streams) == 0 {
		http.Error(w, "configuration unavailable", http.StatusServiceUnavailable)
		return
	}
	cutoff := time.Now().Add(-2 * time.Minute).Unix()
	for _, last := range *streams {
		if last.Load() <= cutoff {
			http.Error(w, "ntfy stream unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func serveHealth(h *healthStatus) {
	srv := http.Server{Addr: healthAddr, Handler: h, ReadHeaderTimeout: 3 * time.Second}
	fatal(srv.ListenAndServe())
}

func checkHealth() error {
	client := http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + healthAddr + "/health")
	if err != nil {
		return errors.New("relay health endpoint unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return errors.New("relay unhealthy")
	}
	return nil
}

func (h *healthStatus) record(ctx context.Context) error {
	now := time.Now().Unix()
	total, connected := 0, 0
	if streams := h.streams.Load(); streams != nil {
		total = len(*streams)
		for _, v := range *streams {
			if v.Load() > now-120 {
				connected++
			}
		}
	}
	_, err := h.db.ExecContext(ctx, "UPDATE runtime SET servers=?,topics=?,connected=?,heartbeat=? WHERE id=1", total, h.topics.Load(), connected, now)
	return err
}
