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
	Chat   string `json:"chat_id"`
	Thread int64  `json:"message_thread_id,omitempty"`
}

type config struct {
	Server string                   `json:"server"`
	Routes map[string][]destination `json:"routes"`
}

func readConfig(data []byte) (config, error) {
	c := config{Server: "https://ntfy.sh"}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return c, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return c, errors.New("expected one JSON object")
	}
	c.Server = strings.TrimRight(strings.TrimSpace(c.Server), "/")
	u, err := url.Parse(c.Server)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return c, errors.New("server must be an HTTPS base URL")
	}
	if len(c.Routes) == 0 {
		return c, errors.New("configure at least one route")
	}
	topicRE := regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$")
	chatRE := regexp.MustCompile("^(-?[1-9][0-9]*|@[a-zA-Z0-9_]+)$")
	for topic, targets := range c.Routes {
		if !topicRE.MatchString(topic) || len(targets) == 0 {
			return c, errors.New("each route needs a valid ntfy topic and at least one destination")
		}
		seen := map[destination]bool{}
		for _, d := range targets {
			if !chatRE.MatchString(d.Chat) || d.Thread < 0 || seen[d] {
				return c, errors.New("invalid or duplicate Telegram destination in route")
			}
			seen[d] = true
		}
	}
	return c, nil
}

type relay struct {
	config
	live          *atomic.Pointer[config]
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
	flag.Parse()
	if err := configureLogging(os.Stderr, os.Getenv("LOG_LEVEL")); err != nil {
		fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	bot := strings.TrimSpace(os.Getenv("TELEGRAM_BOT_TOKEN"))
	r := relay{client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, botURL: "https://api.telegram.org/bot" + bot + "/", token: strings.TrimSpace(os.Getenv("NTFY_TOKEN"))}
	if *check {
		data, err := os.ReadFile(*path)
		if err != nil {
			fatal(err)
		}
		r.config, err = readConfig(data)
		if err != nil {
			fatal(err)
		}
		fmt.Println("configuration valid")
		return
	}
	if !regexp.MustCompile("^[0-9]+:[A-Za-z0-9_-]+$").MatchString(bot) {
		fatal(errors.New("set TELEGRAM_BOT_TOKEN to your BotFather token"))
	}
	if *discover {
		if err := r.discover(ctx, os.Stdout); err != nil {
			fatal(err)
		}
		return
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
	r.live = new(atomic.Pointer[config])
	var stop context.CancelFunc
	var done chan struct{}
	var previousError string
	var since string
reload:
	for {
		data, err := os.ReadFile(path)
		var next config
		if err == nil {
			next, err = readConfig(data)
		}
		current := r.live.Load()
		if err != nil {
			if err.Error() != previousError {
				slog.Error("configuration rejected; waiting for a valid edit", "error", err)
				previousError = err.Error()
			}
		} else {
			if previousError != "" {
				slog.Info("configuration valid again")
				previousError = ""
			}
			if current == nil || !reflect.DeepEqual(*current, next) {
				// Destination-only changes apply to the next message on the open stream.
				if current == nil || current.endpoint() != next.endpoint() {
					if stop != nil {
						stop()
						<-done
					}
					if current == nil || current.Server != next.Server {
						since = fmt.Sprint(time.Now().Unix())
					}
					r.config = next
					r.live.Store(&next)
					var sub context.Context
					sub, stop = context.WithCancel(ctx)
					done = make(chan struct{})
					go func(worker relay, finished chan struct{}) {
						defer close(finished)
						worker.run(sub, ctx, &since)
					}(r, done)
				} else {
					r.live.Store(&next)
				}
				slog.Info("configuration applied", "topics", len(next.Routes))
			}
		}
		for {
			select {
			case <-ctx.Done():
				if stop != nil {
					stop()
					<-done
				}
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

func (r relay) run(ctx, delivery context.Context, since *string) {
	endpoint := r.endpoint()
	delay := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := r.stream(ctx, delivery, endpoint+"?since="+url.QueryEscape(*since), since)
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

func (r relay) stream(ctx, delivery context.Context, endpoint string, since *string) error {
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
		if e.Event != "message" || e.ID == "" || e.ID == *since {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		targets := r.live.Load().Routes[e.Topic]
		parts := split(e.text())
		slog.Debug("notification received", "destinations", len(targets), "parts", len(parts))
	destinations:
		for i, d := range targets {
			for j, part := range parts {
				if delivery.Err() != nil {
					return delivery.Err()
				}
				slog.Debug("sending Telegram message", "destination", i+1, "thread", d.Thread != 0, "part", j+1)
				if err := r.send(delivery, d, part); err != nil {
					if delivery.Err() != nil {
						return delivery.Err()
					}
					slog.Error("Telegram delivery failed", "destination", i+1, "part", j+1, "error", err)
					continue destinations
				}
			}
			slog.Info("Telegram delivery succeeded", "destination", i+1, "parts", len(parts))
		}
		*since = e.ID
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
