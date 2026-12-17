package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/fsnotify/fsnotify"
)

type destination struct {
	Bot    string `json:"bot,omitempty"`
	Chat   string `json:"chat_id"`
	Thread int64  `json:"message_thread_id,omitempty"`
}

type config struct {
	legacy bool
	Token  string                   `json:"token,omitempty"`
	Server string                   `json:"server"`
	Routes map[string][]destination `json:"routes"`
}

var aliasRE = regexp.MustCompile("^[A-Z][A-Z0-9_]*$")
var botRE = regexp.MustCompile("^[0-9]+:[A-Za-z0-9_-]+$")

func readConfig(data []byte) (map[string]config, error) {
	var doc struct {
		config
		Servers []config `json:"servers"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("expected one JSON object")
	}
	if doc.Servers == nil {
		if doc.Server == "" {
			doc.Server = "https://ntfy.sh"
		}
		doc.legacy = true
		doc.Servers = []config{doc.config}
	} else if len(doc.Servers) == 0 || doc.Server != "" || doc.Routes != nil || doc.Token != "" {
		return nil, errors.New("use either a nonempty servers array or top-level routes")
	}
	configs := make(map[string]config)
	for _, c := range doc.Servers {
		c.Server = strings.TrimRight(strings.TrimSpace(c.Server), "/")
		u, err := url.Parse(c.Server)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
			return nil, errors.New("server must be an HTTPS base URL")
		}
		if _, exists := configs[c.Server]; exists {
			return nil, errors.New("duplicate ntfy server")
		}
		if c.Token != "" && !aliasRE.MatchString(c.Token) {
			return nil, errors.New("invalid ntfy token alias")
		}
		if len(c.Routes) == 0 {
			return nil, errors.New("configure at least one route")
		}
		topicRE := regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$")
		chatRE := regexp.MustCompile("^(-?[1-9][0-9]*|@[a-zA-Z0-9_]+)$")
		for topic, targets := range c.Routes {
			if !topicRE.MatchString(topic) || len(targets) == 0 {
				return nil, errors.New("each route needs a valid ntfy topic and at least one destination")
			}
			seen := map[destination]bool{}
			for _, d := range targets {
				if (d.Bot != "" && !aliasRE.MatchString(d.Bot)) || !chatRE.MatchString(d.Chat) || d.Thread < 0 || seen[d] {
					return nil, errors.New("invalid or duplicate Telegram destination in route")
				}
				seen[d] = true
			}
		}
		configs[c.Server] = c
	}
	return configs, nil
}

type relay struct {
	db *store
	config
	live      *atomic.Pointer[config]
	health    *healthStatus
	lastEvent *atomic.Int64

	client        *http.Client
	botURL, token string
}

func configureLogging(out io.Writer, value string) error {
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "info":
		level = slog.LevelInfo
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		return errors.New("LOG_LEVEL must be debug, info, warn, or error")
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: level})))
	return nil
}

func fatal(err error) {
	slog.Error(err.Error())
	os.Exit(1)
}

func main() {
	path := flag.String("config", "config/config.json", "JSON route file")
	discover := flag.Bool("discover", false, "list chat and topic IDs from pending Telegram updates")
	check := flag.Bool("check", false, "validate configuration offline")
	botName := flag.String("bot", "", "bot alias for discovery")
	probe := flag.Bool("healthcheck", false, "check local relay health")
	serve := flag.Bool("serve-health", false, "serve health on loopback")
	stats := flag.Bool("stats", false, "show relay and queue statistics")
	failed := flag.Bool("failed", false, "list failed deliveries")
	retry := flag.Bool("retry-failed", false, "requeue failed deliveries")
	flag.Parse()
	if *probe {
		if err := checkHealth(); err != nil {
			fatal(err)
		}
		return
	}
	if err := configureLogging(os.Stderr, os.Getenv("LOG_LEVEL")); err != nil {
		fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r := relay{client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, health: new(healthStatus)}
	if *check {
		data, err := os.ReadFile(*path)
		if err != nil {
			fatal(err)
		}
		configs, err := readConfig(data)
		if err == nil {
			err = r.resolve(configs, true)
		}
		if err != nil {
			fatal(err)
		}
		fmt.Println("configuration valid")
		return
	}
	if *discover {
		var err error
		r.botURL, err = resolveBot(*botName)
		if err != nil {
			fatal(err)
		}
		if err := r.discover(ctx, os.Stdout, *botName); err != nil {
			fatal(err)
		}
		return
	}
	settings, err := loadSettings()
	if err != nil {
		fatal(err)
	}
	admin := *stats || *failed || *retry
	r.db, err = openStore(settings, !admin)
	if err != nil {
		fatal(err)
	}
	defer r.db.close()
	if admin {
		if err := r.db.report(*failed, *retry); err != nil {
			fatal(err)
		}
		return
	}
	r.health.db = r.db
	slog.Info("database initialized", "workers", settings.workers)
	join := r.startWorkers(ctx)
	defer join()
	if *serve {
		go serveHealth(r.health)
	}
	r.watch(ctx, *path)
}

func wait(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func (r relay) watch(ctx context.Context, path string) {
	// Watch the directory because editors often replace the file on save.
	path = filepath.Clean(path)
	var events <-chan fsnotify.Event
	var failures <-chan error
	watcher, watchErr := fsnotify.NewWatcher()
	if watchErr == nil {
		defer watcher.Close()
		watchErr = watcher.Add(filepath.Dir(path))
		if watchErr == nil {
			events, failures = watcher.Events, watcher.Errors
		}
	}
	if watchErr != nil {
		slog.Warn("file notifications unavailable; checking once per minute", "error", watchErr)
	}
	// A shared filesystem may silently drop host notifications.
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	workers := map[string]*subscription{}
	defer func() {
		for _, w := range workers {
			w.close()
		}
	}()
	var current map[string]config
	var previousError string
reload:
	for {
		data, err := os.ReadFile(path)
		var next map[string]config
		if err == nil {
			next, err = readConfig(data)
		}
		if err == nil {
			err = r.resolve(next, false)
		}
		if err != nil {
			if r.health != nil {
				r.health.valid.Store(false)
			}
			if err.Error() != previousError {
				slog.Error("configuration rejected; waiting for a valid edit", "error", err)
				previousError = err.Error()
			}
		} else {
			if previousError != "" {
				slog.Info("configuration valid again")
				previousError = ""
			}
			if !reflect.DeepEqual(current, next) {
				r.apply(ctx, workers, next)
				current = next
				slog.Info("configuration applied", "servers", len(next))
			}
			if r.health != nil {
				r.health.valid.Store(true)
			}
		}
		for {
			select {
			case <-ctx.Done():

				return
			case event, ok := <-events:
				if !ok {
					events = nil
					continue
				}
				if filepath.Clean(event.Name) == path {
					continue reload
				}
			case err, ok := <-failures:
				if !ok {
					failures = nil
					continue
				}
				slog.Warn("config watcher failed", "error", err)
				continue reload
			case <-ticker.C:
				continue reload
			}
		}
	}
}

func (r config) endpoint() string {
	var topics []string
	for t := range r.Routes {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	return r.Server + "/" + strings.Join(topics, ",") + "/json"
}

func (r relay) run(ctx context.Context) {
	endpoint := r.endpoint()
	delay := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		since, err := r.db.resume(r.config)
		if err == nil {
			err = r.stream(ctx, endpoint+"?since="+url.QueryEscape(since))
		}
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			delay = time.Second
		}
		slog.Warn("reconnecting to ntfy", "error", err, "delay", delay)
		if !wait(ctx, delay) {
			return
		}
		delay = min(delay*2, time.Minute)
	}
}

type event struct {
	Time                                    int64
	ID, Event, Topic, Title, Message, Click string
	Attachment                              *struct{ URL string }
}

func (e event) text() string {
	parts := []string{"[" + e.Topic + "]"}
	for _, s := range []string{e.Title, e.Message, e.Click} {
		if strings.TrimSpace(s) != "" {
			parts = append(parts, s)
		}
	}
	if e.Attachment != nil && e.Attachment.URL != "" {
		parts = append(parts, e.Attachment.URL)
	}
	return strings.Join(parts, "\n")
}

func (r relay) stream(ctx context.Context, endpoint string) error {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	timer := time.AfterFunc(2*time.Minute, cancel)
	defer timer.Stop()
	req, err := http.NewRequestWithContext(streamCtx, "GET", endpoint, nil)
	if err != nil {
		return errors.New("invalid subscription URL")
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return errors.New("ntfy connection failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("ntfy returned HTTP %d", resp.StatusCode)
	}
	if r.lastEvent != nil {
		defer r.lastEvent.Store(0)
	}
	slog.Info("connected to ntfy", "topics", len(r.Routes))
	scan := bufio.NewScanner(resp.Body)
	scan.Buffer(nil, 4<<20)
	for scan.Scan() {
		timer.Reset(2 * time.Minute)
		var e event
		if json.Unmarshal(scan.Bytes(), &e) != nil {
			slog.Warn("skipping malformed ntfy event")
			continue
		}
		if r.lastEvent != nil && (e.Event == "open" || e.Event == "keepalive" || e.Event == "message") {
			r.lastEvent.Store(time.Now().Unix())
		}
		if e.Event != "message" || e.ID == "" {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		targets := r.live.Load().Routes[e.Topic]
		added, err := r.db.enqueue(r.Server, e, targets)
		if err != nil {
			return fmt.Errorf("storing notification: %w", err)
		}
		if added {
			slog.Debug("notification received", "destinations", len(targets))
			slog.Info("notification queued", "destinations", len(targets))
		} else {
			slog.Debug("duplicate or old notification skipped")
		}
	}
	if scan.Err() != nil {
		return errors.New("ntfy stream read failed or timed out")
	}
	return errors.New("ntfy stream closed")
}

// Stay within Telegram's text limit even for supplementary Unicode characters.
func split(s string) []string {
	var parts []string
	start, units := 0, 0
	for i, ch := range s {
		n := 1
		if ch > 0xffff {
			n = 2
		}
		if units+n > 4096 {
			parts = append(parts, s[start:i])
			start = i
			units = 0
		}
		units += n
	}
	return append(parts, s[start:])
}
