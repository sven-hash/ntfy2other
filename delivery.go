package main

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"time"
)

type job struct {
	destination
	id, message           int64
	part, parts, attempts int
	body                  string
}

func (q *store) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// Claim only the oldest unfinished part in a bot/chat/thread. The transaction
// ends before the HTTP call so a slow chat never holds the database lock.
func (q *store) claim(now int64) (job, time.Duration, error) {
	var j job
	tx, err := q.Begin()
	if err != nil {
		return j, 0, err
	}
	defer tx.Rollback()
	var due int64
	err = tx.QueryRow(`SELECT id,message,bot,chat,thread,part,parts,body,attempts,due FROM deliveries d
 WHERE state='pending' AND NOT EXISTS (
 SELECT 1 FROM deliveries p WHERE p.bot=d.bot AND p.chat=d.chat AND p.thread=d.thread
 AND p.id<d.id AND p.state IN ('pending','sending'))
 ORDER BY due,id LIMIT 1`).Scan(&j.id, &j.message, &j.Bot, &j.Chat, &j.Thread, &j.part, &j.parts, &j.body, &j.attempts, &due)
	if errors.Is(err, sql.ErrNoRows) {
		return job{}, 15 * time.Second, nil
	}
	if err != nil {
		return job{}, 0, err
	}
	if due > now {
		return job{}, time.Duration(min(due-now, 15)) * time.Second, nil
	}
	j.attempts++
	if _, err = tx.Exec("UPDATE deliveries SET state='sending',attempts=? WHERE id=?", j.attempts, j.id); err != nil {
		return job{}, 0, err
	}
	return j, 0, tx.Commit()
}

func (q *store) finish(j job, res result, sendErr error, now int64) error {
	if sendErr == nil {
		_, err := q.Exec("UPDATE deliveries SET state='sent',body='',updated=?,reason='' WHERE id=?", now, j.id)
		return err
	}
	if res.Code >= 400 && res.Code < 500 && res.Code != 429 && res.Code != 408 {
		// Don't publish the tail of a message after a permanent failure.
		_, err := q.Exec(`UPDATE deliveries SET state='failed',reason=?,updated=?
 WHERE message=? AND bot=? AND chat=? AND thread=? AND state IN ('sending','pending')`,
			sendErr.Error(), now, j.message, j.Bot, j.Chat, j.Thread)
		return err
	}
	schedule := [...]int64{5, 15, 30, 60, 300, 900}
	delay := min(schedule[min(len(schedule), j.attempts)-1], int64(q.maxDelay/time.Second))
	delay = max(delay, int64(res.Parameters.RetryAfter))
	_, err := q.Exec("UPDATE deliveries SET state='pending',due=?,updated=?,reason=? WHERE id=?", now+delay, now, sendErr.Error(), j.id)
	if err == nil {
		slog.Warn("retrying Telegram delivery", "job", j.id, "attempt", j.attempts, "delay_seconds", delay, "error", sendErr)
	}
	return err
}

func (r relay) deliver(ctx context.Context, j job) error {
	slog.Debug("sending Telegram message", "job", j.id, "thread", j.Thread != 0, "part", j.part)
	res, err := r.send(ctx, j.destination, j.body)
	if ctx.Err() != nil && err != nil {
		return ctx.Err()
	}
	// If recording the result fails, retry the write without sending again.
	for {
		dbErr := r.db.finish(j, res, err, time.Now().Unix())
		if dbErr == nil {
			break
		}
		slog.Error("cannot save delivery result", "error", dbErr)
		if !wait(ctx, 5*time.Second) {
			return ctx.Err()
		}
	}
	if err == nil && j.part == j.parts {
		slog.Info("Telegram delivery succeeded", "job", j.id, "parts", j.parts)
	} else if err != nil && res.Code >= 400 && res.Code < 500 && res.Code != 429 && res.Code != 408 {
		slog.Error("Telegram delivery failed", "job", j.id, "error", err)
	}
	return nil
}

func (r relay) worker(ctx context.Context, i int) {
	q := r.db
	for ctx.Err() == nil {
		q.beats[i].Store(time.Now().Unix())
		j, delay, err := q.claim(time.Now().Unix())
		if err != nil {
			slog.Error("cannot read queue", "error", err)
			if !wait(ctx, 5*time.Second) {
				return
			}
			continue
		}
		if j.id != 0 {
			q.signal()
			if r.deliver(ctx, j) != nil {
				return
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-q.wake:
		case <-time.After(delay):
		}
	}
}

func (r relay) startWorkers(ctx context.Context) func() {
	var wg sync.WaitGroup
	for i := range r.db.workers {
		wg.Add(1)
		go func() { defer wg.Done(); r.worker(ctx, i) }()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		var cleanupAt int64
		for {
			now := time.Now().Unix()
			if now >= cleanupAt {
				if err := r.db.cleanup(now); err != nil {
					slog.Error("database cleanup failed", "error", err)
				} else {
					cleanupAt = now + 3600
				}
			}
			if r.health != nil && r.health.db != nil {
				if err := r.health.record(ctx); err != nil && ctx.Err() == nil {
					slog.Error("database heartbeat failed", "error", err)
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return wg.Wait
}
