package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
)

func resolveBot(name string) (string, error) {
	key := "TELEGRAM_BOT_TOKEN"
	if name != "" {
		if !aliasRE.MatchString(name) {
			return "", errors.New("invalid bot alias")
		}
		key += "_" + name
	}
	token := strings.TrimSpace(os.Getenv(key))
	if !botRE.MatchString(token) {
		return "", fmt.Errorf("missing or invalid %s", key)
	}
	return "https://api.telegram.org/bot" + token + "/", nil
}

// Resolve every referenced credential before applying any part of a reload.
func (r relay) resolve(configs map[string]config, check bool) error {
	for _, c := range configs {
		if c.Token != "" && strings.TrimSpace(os.Getenv("NTFY_TOKEN_"+c.Token)) == "" {
			return fmt.Errorf("missing NTFY_TOKEN_%s", c.Token)
		}
		for _, targets := range c.Routes {
			for _, d := range targets {
				if d.Bot == "" && (r.botURL != "" || (check && os.Getenv("TELEGRAM_BOT_TOKEN") == "")) {
					continue
				}

				if _, err := resolveBot(d.Bot); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

type subscription struct {
	live      atomic.Pointer[config]
	lastEvent atomic.Int64
	stop      context.CancelFunc
	done      chan struct{}
}

func (w *subscription) close() { w.stop(); <-w.done }

func (r relay) apply(ctx context.Context, workers map[string]*subscription, next map[string]config) {
	var events []*atomic.Int64
	for server, w := range workers {
		if _, keep := next[server]; !keep {
			w.close()
			delete(workers, server)
		}
	}
	for server, c := range next {
		w := workers[server]
		if w == nil {
			w = &subscription{}
			workers[server] = w
		} else {
			old := w.live.Load()
			if old.endpoint() == c.endpoint() && old.Token == c.Token && old.legacy == c.legacy {
				w.live.Store(&c)
				events = append(events, &w.lastEvent)
				continue
			}
			w.close()
		}
		w.live.Store(&c)
		events = append(events, &w.lastEvent)
		worker := r
		worker.config = c
		worker.live = &w.live
		worker.lastEvent = &w.lastEvent
		worker.token = ""
		if c.Token != "" {
			worker.token = strings.TrimSpace(os.Getenv("NTFY_TOKEN_" + c.Token))
		} else if c.legacy {
			worker.token = strings.TrimSpace(os.Getenv("NTFY_TOKEN"))
		}
		sub, cancel := context.WithCancel(ctx)
		w.stop = cancel
		w.done = make(chan struct{})
		go func() {
			defer close(w.done)
			worker.run(sub)
		}()
	}
	if r.health != nil {
		r.health.streams.Store(&events)
		count := 0
		for _, c := range next {
			count += len(c.Routes)
		}
		r.health.topics.Store(int64(count))
	}
}
