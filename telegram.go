package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
)

type post struct {
	destination
	Text    string `json:"text"`
	Preview struct {
		Disabled bool `json:"is_disabled"`
	} `json:"link_preview_options"`
}
type result struct {
	OK         bool `json:"ok"`
	Code       int  `json:"error_code"`
	Parameters struct {
		RetryAfter int `json:"retry_after"`
	} `json:"parameters"`
	Updates json.RawMessage `json:"result"`
}

func (r relay) call(ctx context.Context, method string, payload any) (result, error) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	data, err := json.Marshal(payload)
	if err != nil {
		return result{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", r.botURL+method, bytes.NewReader(data))
	if err != nil {
		return result{}, errors.New("invalid Telegram URL")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	// HTTP errors can include the bot token in the request URL.
	if err != nil {
		return result{}, errors.New("Telegram connection failed")
	}
	defer resp.Body.Close()
	var res result
	err = json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&res)
	if resp.StatusCode != 200 || err != nil || !res.OK {
		if res.Code == 0 {
			res.Code = resp.StatusCode
		}
		return res, fmt.Errorf("Telegram %s failed (code %d)", method, res.Code)
	}
	return res, nil
}

func (r relay) send(ctx context.Context, d destination, text string) error {
	if d.Bot != "" || r.botURL == "" {
		url, err := resolveBot(d.Bot)
		if err != nil {
			return err
		}
		r.botURL = url
		d.Bot = ""
	}
	p := post{destination: d, Text: text}
	for attempt := 0; ; attempt++ {
		res, err := r.call(ctx, "sendMessage", p)
		if err == nil || attempt == 3 || (res.Code != 0 && res.Code != 429 && res.Code < 500) {
			return err
		}
		delay := max(1<<attempt, res.Parameters.RetryAfter)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		slog.Warn("retrying Telegram delivery", "retry", attempt+1, "delay", time.Duration(delay)*time.Second, "error", err)
		if !wait(ctx, time.Duration(delay)*time.Second) {
			return ctx.Err()
		}
	}
}

func (r relay) discover(ctx context.Context, out io.Writer, bot string) error {
	res, err := r.call(ctx, "getUpdates", struct{}{})
	if err != nil {
		return err
	}
	type message struct {
		Chat   struct{ ID int64 }
		Thread int64 `json:"message_thread_id"`
	}
	var updates []struct {
		Message *message
		Post    *message `json:"channel_post"`
	}
	if err := json.Unmarshal(res.Updates, &updates); err != nil {
		return err
	}
	seen := map[destination]bool{}
	for _, u := range updates {
		for _, m := range []*message{u.Message, u.Post} {
			if m == nil {
				continue
			}
			d := destination{Bot: bot, Chat: fmt.Sprint(m.Chat.ID), Thread: m.Thread}
			if !seen[d] {
				data, _ := json.Marshal(d)
				fmt.Fprintln(out, string(data))
				seen[d] = true
			}
		}
	}
	if len(seen) == 0 {
		fmt.Fprintln(out, "No pending messages. Send a command in the target group or topic, or post in the channel, then try again.")
	}
	return nil
}
