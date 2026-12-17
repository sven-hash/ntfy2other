package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMultipleServers(t *testing.T) {
	t.Setenv("NTFY_TOKEN", "never-forward")
	t.Setenv("NTFY_TOKEN_PRIVATE", "secret")
	t.Setenv("TELEGRAM_BOT_TOKEN", "111:default")
	t.Setenv("TELEGRAM_BOT_TOKEN_OPS", "222:ops")
	configs, err := readConfig([]byte(`{"servers":[
 {"server":"https://a.test","routes":{"alerts":[{"chat_id":"-1"}]}},
 {"server":"https://b.test","token":"PRIVATE","routes":{"alerts":[{"bot":"OPS","chat_id":"-2","message_thread_id":42}]}}
 ]}`))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	workers := map[string]*subscription{}
	var join func()
	defer func() {
		cancel()
		if join != nil {
			join()
		}
		for _, w := range workers {
			w.close()
		}
	}()
	posts := make(chan string, 4)
	h := new(healthStatus)
	r := relay{health: h, client: &http.Client{Transport: transport(func(req *http.Request) *http.Response {
		if req.Method == "GET" {
			expected := ""
			if req.URL.Host == "b.test" {
				expected = "Bearer secret"
			}
			if req.Header.Get("Authorization") != expected {
				t.Error("wrong server credentials")
			}
			reader, writer := io.Pipe()
			go func() {
				defer writer.Close()
				io.WriteString(writer, `{"event":"message","id":"same","topic":"alerts","message":"`+req.URL.Host+`"}`+"\n")
				<-req.Context().Done()
			}()
			return &http.Response{StatusCode: 200, Body: reader}
		}
		var body struct {
			post
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body.Preview.Disabled || body.Bot != "" || (body.Chat == "-2" && body.Thread != 42) {
			t.Error("incorrect Telegram payload")
		}
		posts <- req.URL.Path + body.Chat + body.Text
		return reply(200, `{"ok":true}`)
	})}}
	if err := r.resolve(configs, false); err != nil {
		t.Fatal(err)
	}
	status := func(want int) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/health", nil))
		if rec.Code != want {
			t.Fatalf("health %d, want %d", rec.Code, want)
		}
	}
	status(503)
	r.db = testStore(t)
	join = r.startWorkers(ctx)
	r.apply(ctx, workers, configs)
	h.valid.Store(true)
	expected := map[string]bool{"/bot111:default/sendMessage-1[alerts]\na.test": true, "/bot222:ops/sendMessage-2[alerts]\nb.test": true}
	for range 2 {
		select {
		case got := <-posts:
			if !expected[got] {
				t.Fatal("wrong routing")
			}
			delete(expected, got)
		case <-ctx.Done():
			t.Fatal("subscription timed out")
		}
	}
	status(204)
	h.valid.Store(false)
	status(503)
	h.valid.Store(true)
	workers["https://a.test"].lastEvent.Store(time.Now().Add(-3 * time.Minute).Unix())
	status(503)
	delete(configs, "https://a.test")
	r.apply(ctx, workers, configs)
	status(204)
	t.Setenv("TELEGRAM_BOT_TOKEN_OPS", "")
	if err := r.resolve(configs, false); err == nil || !strings.Contains(err.Error(), "TELEGRAM_BOT_TOKEN_OPS") {
		t.Fatal("missing bot accepted")
	}
}

func TestInvalidServers(t *testing.T) {
	for _, data := range []string{
		`{"servers":[]}`,
		`{"servers":[{"server":"https://a.test","routes":{"a":[{"chat_id":"-1"}]}},{"server":"https://a.test/","routes":{"b":[{"chat_id":"-2"}]}}]}`,
		`{"servers":[{}],"routes":{"a":[{"chat_id":"-1"}]}}`,
		`{"routes":{"a":[{"chat_id":"-1","bot":"111:secret"}]}}`,
	} {
		if _, err := readConfig([]byte(data)); err == nil {
			t.Error("invalid configuration accepted")
		}
	}
}
