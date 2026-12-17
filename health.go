package main

import (
	"errors"
	"net/http"
	"sync/atomic"
	"time"
)

const healthAddr = "127.0.0.1:8099"

type healthStatus struct {
	valid   atomic.Bool
	streams atomic.Pointer[[]*atomic.Int64]
}

func (h *healthStatus) ServeHTTP(w http.ResponseWriter, req *http.Request) {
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
		return errors.New("invalid configuration or unavailable ntfy stream")
	}
	return nil
}
