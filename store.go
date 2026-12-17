package main

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type settings struct {
	path                           string
	workers, dedupDays, failedDays int
	maxDelay                       time.Duration
}

func loadSettings() (settings, error) {
	s := settings{path: os.Getenv("DB_PATH"), workers: 4, dedupDays: 7, failedDays: 30, maxDelay: 15 * time.Minute}
	if s.path == "" {
		s.path = "data/ntfy2other.db"
	}
	for key, dst := range map[string]*int{"DELIVERY_WORKERS": &s.workers, "DEDUP_RETENTION_DAYS": &s.dedupDays, "FAILED_RETENTION_DAYS": &s.failedDays} {
		if v := os.Getenv(key); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > 36500 || key == "DELIVERY_WORKERS" && n > 64 {
				return s, fmt.Errorf("invalid %s", key)
			}
			*dst = n
		}
	}
	if v := os.Getenv("RETRY_MAX_DELAY"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second {
			return s, errors.New("invalid RETRY_MAX_DELAY")
		}
		s.maxDelay = d
	}
	return s, nil
}

type store struct {
	*sql.DB
	settings
	lock  *os.File
	wake  chan struct{}
	beats []atomic.Int64
}

const schema = `
CREATE TABLE subscriptions(
 server TEXT, topic TEXT, started INTEGER NOT NULL, stamp INTEGER NOT NULL,
 last_id TEXT NOT NULL DEFAULT '', PRIMARY KEY(server,topic));
CREATE TABLE messages(
 id INTEGER PRIMARY KEY, server TEXT, topic TEXT, event_id TEXT,
 received INTEGER NOT NULL, duplicates INTEGER NOT NULL DEFAULT 0,
 UNIQUE(server,topic,event_id));
CREATE TABLE deliveries(
 id INTEGER PRIMARY KEY, message INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
 bot TEXT NOT NULL, chat TEXT NOT NULL, thread INTEGER NOT NULL,
 part INTEGER NOT NULL, parts INTEGER NOT NULL, body TEXT NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
 due INTEGER NOT NULL DEFAULT 0, updated INTEGER NOT NULL, reason TEXT NOT NULL DEFAULT '',
 UNIQUE(message,bot,chat,thread,part));
CREATE INDEX ordered ON deliveries(bot,chat,thread,id) WHERE state IN ('pending','sending');
CREATE INDEX ready ON deliveries(state,due,id);
CREATE TABLE runtime(id INTEGER PRIMARY KEY,servers INTEGER,topics INTEGER,connected INTEGER, heartbeat INTEGER);
INSERT INTO runtime VALUES(1,0,0,0,0);
PRAGMA user_version=1;`

func openStore(s settings, daemon bool) (*store, error) {
	path, err := filepath.Abs(s.path)
	if err != nil {
		return nil, err
	}
	q := &store{settings: s, wake: make(chan struct{}, s.workers), beats: make([]atomic.Int64, s.workers)}
	ok := false
	defer func() {
		if !ok {
			q.close()
		}
	}()
	if daemon {
		if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return nil, err
		}
		q.lock, err = os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		if err = syscall.Flock(int(q.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			return nil, fmt.Errorf("cannot exclusively lock relay database: %w", err)
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		f.Close()
	}
	u := url.URL{Scheme: "file", Path: path}
	q.DB, err = sql.Open("sqlite3", u.String()+"?mode=rw&_busy_timeout=5000&_foreign_keys=on&_journal_mode=WAL&_synchronous=FULL&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	q.SetMaxOpenConns(1)
	tx, err := q.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var version int
	if err = tx.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		return nil, err
	}
	switch {
	case version == 0 && daemon:
		if _, err = tx.Exec(schema); err != nil {
			return nil, err
		}
	case version != 1:
		return nil, fmt.Errorf("unsupported database schema %d", version)
	}
	// Only the process holding the exclusive daemon lock can reclaim interrupted work.
	if daemon {
		if _, err = tx.Exec("UPDATE deliveries SET state='pending' WHERE state='sending'"); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	ok = true
	return q, nil
}

func (q *store) close() {
	if q.DB != nil {
		q.DB.Close()
	}
	if q.lock != nil {
		q.lock.Close()
	}
}

// A combined stream must start at the earliest topic cursor. Replay the
// boundary second too: ntfy events can share a timestamp.
func (q *store) resume(c config) (string, error) {
	tx, err := q.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	now := time.Now().Unix()
	earliest := now
	var id string
	for topic := range c.Routes {
		if _, err = tx.Exec("INSERT OR IGNORE INTO subscriptions(server,topic,started,stamp) VALUES(?,?,?,?)", c.Server, topic, now, now); err != nil {
			return "", err
		}
		var stamp int64
		if err = tx.QueryRow("SELECT stamp,last_id FROM subscriptions WHERE server=? AND topic=?", c.Server, topic).Scan(&stamp, &id); err != nil {
			return "", err
		}
		earliest = min(earliest, stamp)
	}
	if err = tx.Commit(); err != nil {
		return "", err
	}
	if len(c.Routes) == 1 && id != "" {
		return id, nil
	}
	return strconv.FormatInt(earliest-1, 10), nil
}

func (q *store) enqueue(server string, e event, targets []destination) (bool, error) {
	if len(targets) == 0 {
		return false, nil
	}
	tx, err := q.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	now := time.Now().Unix()
	if e.Time == 0 {
		e.Time = now
	}
	var start int64
	if err = tx.QueryRow("SELECT started FROM subscriptions WHERE server=? AND topic=?", server, e.Topic).Scan(&start); err != nil {
		return false, err
	}
	if e.Time < start {
		return false, nil
	}
	res, err := tx.Exec("INSERT INTO messages(server,topic,event_id,received) VALUES(?,?,?,?) ON CONFLICT DO NOTHING", server, e.Topic, e.ID, now)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		_, err = tx.Exec("UPDATE messages SET duplicates=duplicates+1 WHERE server=? AND topic=? AND event_id=?", server, e.Topic, e.ID)
		if err != nil {
			return false, err
		}
		return false, tx.Commit()
	}
	id, err := res.LastInsertId()
	if err != nil {
		return false, err
	}
	parts := split(e.text())
	for _, d := range targets {
		for i, body := range parts {
			_, err = tx.Exec(`INSERT INTO deliveries(message,bot,chat,thread,part,parts,body,updated) VALUES(?,?,?,?,?,?,?,?)`, id, d.Bot, d.Chat, d.Thread, i+1, len(parts), body, now)
			if err != nil {
				return false, err
			}
		}
	}
	_, err = tx.Exec(`UPDATE subscriptions SET last_id=?,stamp=? WHERE server=? AND topic=? AND stamp<=?`, e.ID, e.Time, server, e.Topic, e.Time)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	q.signal()
	return true, nil
}

func (q *store) cleanup(now int64) error {
	tx, err := q.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec("DELETE FROM deliveries WHERE state='failed' AND updated<?", now-int64(q.failedDays)*86400); err != nil {
		return err
	}
	_, err = tx.Exec(`DELETE FROM messages WHERE received<? AND NOT EXISTS
 (SELECT 1 FROM deliveries WHERE message=messages.id AND state!='sent')`, now-int64(q.dedupDays)*86400)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (q *store) report(failed, retry bool) error {
	if retry {
		result, err := q.Exec("UPDATE deliveries SET state='pending',due=0,reason='' WHERE state='failed'")
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		fmt.Println("Requeued parts:", n)
		return err
	}
	if failed {
		rows, err := q.Query("SELECT id,bot,chat,thread,part,attempts,reason FROM deliveries WHERE state='failed' ORDER BY id")
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id, thread, part, attempts int64
			var bot, chat, reason string
			if err = rows.Scan(&id, &bot, &chat, &thread, &part, &attempts, &reason); err != nil {
				return err
			}
			if bot == "" {
				bot = "default"
			}
			fmt.Printf("id=%d bot=%s chat=%s thread=%d part=%d attempts=%d reason=%s\n", id, bot, chat, thread, part, attempts, reason)
		}
		return rows.Err()
	}
	var servers, topics, connected, beat int64
	if err := q.QueryRow("SELECT servers,topics,connected,heartbeat FROM runtime").Scan(&servers, &topics, &connected, &beat); err != nil {
		return err
	}
	if beat < time.Now().Unix()-45 {
		fmt.Println("Relay status unavailable (stale heartbeat)")
	} else {
		fmt.Printf("Connected servers: %d/%d\nSubscribed topics: %d\n", connected, servers, topics)
	}
	for _, item := range []struct{ label, query string }{
		{"Pending parts", "SELECT count(*) FROM deliveries WHERE state IN ('pending','sending')"},
		{"Failed parts", "SELECT count(*) FROM deliveries WHERE state='failed'"},
		{"Delivered parts today (UTC)", "SELECT count(*) FROM deliveries WHERE state='sent' AND updated>=unixepoch('now','start of day')"},
		{"Duplicates skipped (retained)", "SELECT coalesce(sum(duplicates),0) FROM messages"},
		{"Database bytes", "SELECT page_count*page_size FROM pragma_page_count(),pragma_page_size()"},
	} {
		var n int64
		if err := q.QueryRow(item.query).Scan(&n); err != nil {
			return err
		}
		fmt.Printf("%s: %d\n", item.label, n)
	}
	return nil
}
