package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type transport func(*http.Request) *http.Response

func (f transport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req), nil }
func reply(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}

func TestLogging(t *testing.T) {
	original := slog.Default()
	defer slog.SetDefault(original)
	if configureLogging(io.Discard, "invalid") == nil {
		t.Fatal("accepted invalid LOG_LEVEL")
	}
	for _, tc := range []struct {
		value string
		level slog.Level
	}{
		{"", slog.LevelInfo}, {"info", slog.LevelInfo}, {"DEBUG", slog.LevelDebug}, {"warn", slog.LevelWarn}, {"error", slog.LevelError},
	} {
		t.Run(tc.value, func(t *testing.T) {
			var out strings.Builder
			if err := configureLogging(&out, tc.value); err != nil {
				t.Fatal(err)
			}
			checkForward(t)
			logs := out.String()
			for _, test := range []struct {
				msg   string
				level slog.Level
				count int
			}{
				{"Telegram delivery failed", slog.LevelError, 1},
				{"skipping malformed ntfy event", slog.LevelWarn, 1},
				{"Telegram delivery succeeded", slog.LevelInfo, 2},
				{"sending Telegram message", slog.LevelDebug, 3},
				{"notification received", slog.LevelDebug, 1},
			} {
				want := test.count
				if test.level < tc.level {
					want = 0
				}
				if strings.Count(logs, test.msg) != want {
					t.Errorf("expected %d occurrences of %q in %s", want, test.msg, logs)
				}
			}
			for _, secret := range []string{"private", "bottest", "@channel", "-123", "-456", "alerts", "example.org", "Test", "Hi", "next"} {
				if strings.Contains(logs, secret) {
					t.Errorf("unexpected %q in logs", secret)
				}
			}
		})
	}
}

func checkForward(t *testing.T) {
	t.Helper()
	configs, err := readConfig([]byte(`{"routes":{"alerts":[{"chat_id":"@channel"},{"chat_id":"-123"},{"chat_id":"-456","message_thread_id":42}],"other":[{"chat_id":"-789"}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	c := configs["https://ntfy.sh"]
	var sent []map[string]any
	r := relay{config: c, token: "private", botURL: "https://api.telegram.org/bottest/"}
	r.client = &http.Client{Transport: transport(func(req *http.Request) *http.Response {
		if req.URL.Host == "ntfy.sh" {
			if req.Header.Get("Authorization") != "Bearer private" {
				t.Error("missing auth")
			}
			return reply(200, `{"event":"open"}
{"event":"keepalive"}
malformed
{"event":"message","topic":"alerts","id":"next","title":"Test","message":"Hi","attachment":{"url":"https://example.org/file"}}
`)
		}
		if req.URL.Path != "/bottest/sendMessage" || req.Method != "POST" || req.Header.Get("Authorization") != "" {
			t.Errorf("unexpected Telegram request")
		}
		var p map[string]any
		if err := json.NewDecoder(req.Body).Decode(&p); err != nil {
			t.Error(err)
		}
		sent = append(sent, p)
		if len(sent) == 1 {
			return reply(403, `{"ok":false,"error_code":403}`)
		}
		return reply(200, `{"ok":true}`)
	})}
	r.db = testStore(t)
	if _, err := r.db.resume(c); err != nil {
		t.Fatal(err)
	}
	r.live = new(atomic.Pointer[config])
	r.live.Store(&c)
	r.stream(context.Background(), c.Server+"/alerts,other/json")
	for range 3 {
		j, _, err := r.db.claim(time.Now().Unix())
		if err != nil || j.id == 0 {
			t.Fatal("claim", err)
		}
		if err = r.deliver(context.Background(), j); err != nil {
			t.Fatal(err)
		}
	}
	if len(sent) != 3 {
		t.Fatal("posts", sent)
	}
	for i, want := range []string{"@channel", "-123", "-456"} {
		if sent[i]["chat_id"] != want || sent[i]["text"] != "[alerts]\nTest\nHi\nhttps://example.org/file" {
			t.Error(sent[i])
		}
		if i < 2 && sent[i]["message_thread_id"] != nil {
			t.Error("unexpected thread")
		}
	}
	if sent[2]["message_thread_id"] != float64(42) {
		t.Error(sent[2])
	}
}

func TestConfig(t *testing.T) {
	for _, s := range []string{`{}`, `{"routes":{"test":[]}}`, `{"routes":{"test":[{"chat_id":"-123","thread_id":3}]}}`, `{"routes":{"test":[{"chat_id":"-123","message_thread_id":-1}]}}`, `{"routes":{"a/b":[{"chat_id":"-1"}]}}`} {
		if _, err := readConfig([]byte(s)); err == nil {
			t.Error(s)
		}
	}
}

func TestSplit(t *testing.T) {
	s := strings.Repeat("x", 4095) + "🚀!"
	parts := split(s)
	if len(parts) != 2 || parts[1] != "🚀!" || strings.Join(parts, "") != s {
		t.Fatal("incorrect Unicode split")
	}
}

func TestDiscover(t *testing.T) {
	r := relay{botURL: "https://api.telegram.org/bottest/", client: &http.Client{Transport: transport(func(req *http.Request) *http.Response {
		if req.URL.Path != "/bottest/getUpdates" {
			t.Error(req.URL.Path)
		}
		return reply(200, `{"ok":true,"result":[{"message":{"chat":{"id":-123},"message_thread_id":42}},{"channel_post":{"chat":{"id":-456}}}]}`)
	})}}
	var out strings.Builder
	if err := r.discover(context.Background(), &out, ""); err != nil {
		t.Fatal(err)
	}
	if out.String() != `{"chat_id":"-123","message_thread_id":42}
{"chat_id":"-456"}
` {
		t.Error(out.String())
	}
}

func TestReload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	path := t.TempDir() + "/config.json"
	save := func(data string) {
		if err := os.WriteFile(path+".new", []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".new", path); err != nil {
			t.Fatal(err)
		}
	}
	save("{")
	streams := make(chan *http.Request, 2)
	sent := make(chan post, 2)
	reader, writer := io.Pipe()
	defer writer.Close()
	r := relay{botURL: "https://telegram.test/", client: &http.Client{Transport: transport(func(req *http.Request) *http.Response {
		if req.URL.Host == "ntfy.sh" {
			streams <- req
			if req.URL.Path == "/a/json" {
				go func() { <-req.Context().Done(); reader.Close() }()
				return &http.Response{StatusCode: 200, Body: reader}
			}
			<-req.Context().Done()
			return reply(503, "")
		}
		var p post
		if err := json.NewDecoder(req.Body).Decode(&p); err != nil {
			t.Error(err)
		}
		sent <- p
		return reply(200, `{"ok":true}`)
	})}}
	r.db = testStore(t)
	join := r.startWorkers(ctx)
	defer join()
	done := make(chan struct{})
	go func() { defer close(done); r.watch(ctx, path) }()
	defer func() { cancel(); <-done }()
	nextStream := func() *http.Request {
		select {
		case req := <-streams:
			return req
		case <-ctx.Done():
			t.Fatal("missing subscription")
			return nil
		}
	}
	time.Sleep(30 * time.Millisecond)
	save(`{"routes":{"a":[{"chat_id":"-1"}]}}`)
	if nextStream().URL.Path != "/a/json" {
		t.Fatal("wrong subscription")
	}
	check := func(id, chat string) {
		time.Sleep(50 * time.Millisecond)
		if _, err := io.WriteString(writer, `{"event":"message","id":"`+id+`","topic":"a","message":"test"}`+"\n"); err != nil {
			t.Fatal(err)
		}
		select {
		case p := <-sent:
			if p.Chat != chat {
				t.Fatalf("sent to %s instead of %s", p.Chat, chat)
			}
		case <-ctx.Done():
			t.Fatal("missing post")
		}
	}
	save(`{"routes":{}}`)
	check("first", "-1")
	save(`{"routes":{"a":[{"chat_id":"-2"}]}}`)
	check("second", "-2")
	// Also exercise an editor that writes in place.
	if err := os.WriteFile(path, []byte(`{"routes":{"b":[{"chat_id":"-3"}]}}`), 0600); err != nil {
		t.Fatal(err)
	}
	req := nextStream()
	if req.URL.Path != "/b/json" || req.URL.Query().Get("since") == "" || req.URL.Query().Get("since") == "second" {
		t.Fatal(req.URL)
	}
}
