package main

import (
	"errors"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func testStore(t *testing.T) *store {
	t.Helper()
	q, err := openStore(settings{path: t.TempDir() + "/relay.db", workers: 4, dedupDays: 7, failedDays: 30, maxDelay: 15 * time.Minute}, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.close)
	return q
}

func TestRestartAndDedup(t *testing.T) {
	q := testStore(t)
	d := destination{Chat: "-1", Bot: "A", Thread: 42}
	c := config{Server: "https://one.test", Routes: map[string][]destination{"topic": {d}}}
	if _, err := q.resume(c); err != nil {
		t.Fatal(err)
	}
	ev := event{Topic: "topic", ID: "one", Message: strings.Repeat("X", 5000)}
	add := func(e event, want bool) {
		t.Helper()
		added, err := q.enqueue(c.Server, e, []destination{d})
		if err != nil || added != want {
			t.Fatal("enqueue", added, err)
		}
	}
	add(ev, true)
	add(ev, false)
	now := time.Now().Unix()
	claim := func(part int) job {
		t.Helper()
		j, _, err := q.claim(now)
		if err != nil || j.part != part {
			t.Fatal("part", j.part, err)
		}
		return j
	}
	first := claim(1)
	if err := q.finish(first, result{}, nil, now); err != nil {
		t.Fatal(err)
	}
	second := claim(2)
	if other, err := openStore(q.settings, true); err == nil {
		other.close()
		t.Fatal("second relay lock acquired")
	}
	admin, err := openStore(q.settings, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = admin.report(false, false); err != nil {
		t.Fatal(err)
	}
	admin.close()
	claim(0)
	q.close()
	q, err = openStore(q.settings, true)
	if err != nil {
		t.Fatal(err)
	}
	defer q.close()
	if since, err := q.resume(c); err != nil || since != ev.ID {
		t.Fatal(since, err)
	}
	add(ev, false)
	resumed := claim(2)
	if resumed.id != second.id || resumed.attempts != 2 {
		t.Fatal("did not resume interrupted part")
	}
	if err = q.finish(resumed, result{}, nil, now); err != nil {
		t.Fatal(err)
	}
	claim(0)
	var size int
	if err = q.QueryRow("SELECT sum(length(body)) FROM deliveries").Scan(&size); err != nil || size != 0 {
		t.Fatal("retained sent content", err)
	}
	add(event{Topic: "topic", ID: "two", Message: ev.Message}, true)
	if err = q.cleanup(now + 8*86400); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = q.QueryRow("SELECT count(*) FROM messages").Scan(&count); err != nil || count != 1 {
		t.Fatal("cleanup lost pending or retained sent", count, err)
	}
}

func TestRetryOrdering(t *testing.T) {
	q := testStore(t)
	c := config{Server: "https://one.test", Routes: map[string][]destination{"topic": nil}}
	if _, err := q.resume(c); err != nil {
		t.Fatal(err)
	}
	a, b := destination{Chat: "-1"}, destination{Chat: "-2"}
	for _, id := range []string{"one", "two"} {
		if _, err := q.enqueue(c.Server, event{Topic: "topic", ID: id, Message: id}, []destination{a, b}); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().Unix()
	claim := func(chat string) job {
		t.Helper()
		j, _, err := q.claim(now)
		if err != nil || j.Chat != chat {
			t.Fatal(chat, j.Chat, err)
		}
		return j
	}
	finish := func(j job, res result, err error) {
		t.Helper()
		if e := q.finish(j, res, err, now); e != nil {
			t.Fatal(e)
		}
	}
	rate := result{Code: 429}
	rate.Parameters.RetryAfter = 120
	failure := errors.New("failed")
	first := claim(a.Chat)
	finish(first, rate, failure)
	finish(claim(b.Chat), result{}, nil)
	finish(claim(b.Chat), result{Code: 403}, failure)
	now += 119
	claim("")
	now++
	retry := claim(a.Chat)
	if retry.id != first.id {
		t.Fatal("out of order")
	}
	finish(retry, result{}, nil)
	finish(claim(a.Chat), result{}, nil)
	claim("")
	if err := q.report(false, true); err != nil {
		t.Fatal(err)
	}
	if j := claim(b.Chat); j.attempts != 2 {
		t.Fatal("failed retry")
	}
}

func TestAtomicRollback(t *testing.T) {
	q := testStore(t)
	c := config{Server: "https://one.test", Routes: map[string][]destination{"topic": nil}}
	start, err := q.resume(c)
	if err != nil {
		t.Fatal(err)
	}
	d := destination{Chat: "-1"}
	e := event{ID: "id", Topic: "topic"}
	if _, err = q.enqueue(c.Server, e, []destination{d, d}); err == nil {
		t.Fatal("expected unique failure")
	}
	if after, err := q.resume(c); err != nil || after != start {
		t.Fatal("cursor advanced", after, err)
	}
	if added, err := q.enqueue(c.Server, e, []destination{d}); err != nil || !added {
		t.Fatal("message lost", err)
	}
}

func TestCombinedRecovery(t *testing.T) {
	q := testStore(t)
	c := config{Server: "https://one.test", Routes: map[string][]destination{"a": nil, "b": nil}}
	if _, err := q.resume(c); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	for i, topic := range []string{"a", "b"} {
		added, err := q.enqueue(c.Server, event{ID: "same", Time: now + int64(i), Topic: topic}, []destination{{Chat: "-1"}})
		if err != nil || !added {
			t.Fatal("overlapping IDs", err)
		}
	}
	if since, err := q.resume(c); err != nil || since != strconv.FormatInt(now-1, 10) {
		t.Fatal(since, err)
	}
	if added, err := q.enqueue(c.Server, event{ID: "old", Time: now - 3600, Topic: "a"}, []destination{{Chat: "-1"}}); err != nil || added {
		t.Fatal("old replay accepted", err)
	}
}

func TestDatabaseAndWorkerHealth(t *testing.T) {
	q := testStore(t)
	h := healthStatus{db: q}
	h.valid.Store(true)
	now := time.Now().Unix()
	last := new(atomic.Int64)
	last.Store(now)
	h.streams.Store(&[]*atomic.Int64{last})
	status := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/health", nil))
		if w.Code != want {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	for i := range q.beats {
		q.beats[i].Store(now)
	}
	status(204)
	q.beats[0].Store(now - 70)
	status(503)
	q.beats[0].Store(now)
	if _, err := q.Exec("PRAGMA query_only=ON"); err != nil {
		t.Fatal(err)
	}
	status(503)
}

func TestOutageSurvivesRestart(t *testing.T) {
	q := testStore(t)
	c := config{Server: "https://one.test", Routes: map[string][]destination{"a": nil}}
	if _, err := q.resume(c); err != nil {
		t.Fatal(err)
	}
	if _, err := q.enqueue(c.Server, event{ID: "one", Topic: "a"}, []destination{{Chat: "-1"}}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	j, _, err := q.claim(now)
	if err != nil {
		t.Fatal(err)
	}
	if err = q.finish(j, result{Code: 503}, errors.New("offline"), now); err != nil {
		t.Fatal(err)
	}
	q.close()
	q, err = openStore(q.settings, true)
	if err != nil {
		t.Fatal(err)
	}
	defer q.close()
	if early, delay, err := q.claim(now + 4); err != nil || early.id != 0 || delay != time.Second {
		t.Fatal("lost retry schedule", delay, err)
	}
	if next, _, err := q.claim(now + 5); err != nil || next.id != j.id || next.attempts != 2 {
		t.Fatal("lost queued part", err)
	}
}
