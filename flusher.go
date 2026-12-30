package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"time"
)

// retryableErr signals that the gateway response merits another attempt
// (5xx, 408, 429). 4xx other than those is a client problem retrying won't
// fix.
type retryableErr struct{ err error }

func (r *retryableErr) Error() string { return r.err.Error() }
func (r *retryableErr) Unwrap() error { return r.err }

func isRetryable(err error) bool {
	var re *retryableErr
	return errors.As(err, &re)
}

// tooLargeErr is a 413. The same body can never succeed, but a smaller one
// can, so the caller splits rather than retries. maxBytes and maxEvents are
// the limits mesh0 names in its answer (`max_bytes` when the body was too big,
// `max_events` when the array was too long); 0 when the answer names none, as
// a proxy's own 413 does not.
type tooLargeErr struct {
	err       error
	maxBytes  int
	maxEvents int
}

func (t *tooLargeErr) Error() string { return t.err.Error() }
func (t *tooLargeErr) Unwrap() error { return t.err }

// postJSON performs a single POST with bearer auth. Returns *retryableErr for
// transient failures (network, 5xx, 408, 429) so callers can decide to retry,
// and *tooLargeErr for a 413 so they can split.
func postJSON(parent context.Context, client *http.Client, url, apiKey string, body []byte) error {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("User-Agent", "mesh0-metrics-agent/"+Version)

	resp, err := client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return err
		}
		return &retryableErr{err: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	excerpt, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	httpErr := fmt.Errorf("gateway %d: %s", resp.StatusCode, string(excerpt))
	if resp.StatusCode >= 500 || resp.StatusCode == 408 || resp.StatusCode == 429 {
		return &retryableErr{err: httpErr}
	}
	if resp.StatusCode == http.StatusRequestEntityTooLarge {
		var limits struct {
			MaxBytes  int `json:"max_bytes"`
			MaxEvents int `json:"max_events"`
		}
		_ = json.Unmarshal(excerpt, &limits) // not JSON: no limits, plain halving
		return &tooLargeErr{err: httpErr, maxBytes: limits.MaxBytes, maxEvents: limits.MaxEvents}
	}
	return httpErr
}

// eventsFlusher pulls EventBatch values off `in` and POSTs each as
// {"events":[...]} to the configured events endpoint. Retries with
// exponential backoff + jitter on 429/5xx/network up to MaxRetries, then
// drops the batch and increments DropsFlushFailed. A 413 splits the batch
// instead (see send).
type eventsFlusher struct {
	in            <-chan EventBatch
	url           string
	apiKey        string
	httpClient    *http.Client
	log           *slog.Logger
	stats         *selfStats
	pipelineStats *pipelineStats // optional; nil when not multi-tenant routed
	maxRetries    int
	ctx           context.Context

	// rng is intentionally unsynchronised; only run() touches it.
	rng *rand.Rand
}

func newEventsFlusher(in <-chan EventBatch, cfg Config, log *slog.Logger, stats *selfStats) *eventsFlusher {
	return newEventsFlusherWithKey(in, cfg, cfg.APIKey, log, stats)
}

func newEventsFlusherWithKey(in <-chan EventBatch, cfg Config, apiKey string, log *slog.Logger, stats *selfStats) *eventsFlusher {
	return &eventsFlusher{
		in:         in,
		url:        cfg.GatewayURL + cfg.EventsPath,
		apiKey:     apiKey,
		httpClient: &http.Client{Timeout: 30 * time.Second},
		log:        log,
		stats:      stats,
		maxRetries: cfg.MaxRetries,
		ctx:        context.Background(),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (f *eventsFlusher) run() {
	for batch := range f.in {
		f.send(batch)
	}
}

// batchPart is a run of a batch's events that travels as one POST. stripped
// marks a lone event already reduced to its attributes.
type batchPart struct {
	events   []json.RawMessage
	stripped bool
}

// send delivers one batch. Every event in it ends in exactly one counter:
// events_sent, drops.too_large, drops.flush_failed or drops.shutdown.
//
// A 413 is answered by splitting: the refused part is halved and each half is
// sent on its own, until it fits. Only the refused part is split, so events
// the gateway already took are never sent twice. A lone event still refused
// is sent once more without its `data`; refused even then, it alone is dropped
// (drops.too_large).
//
// A split is not a retry, and it does not buy more of them: the parts share
// the batch's one retry budget, so a failing gateway holds the flusher no
// longer for a split batch than for a whole one. Once the budget is spent the
// rest of the batch is dropped (drops.flush_failed), as is whatever is
// unsent when shutdown cancels the flusher (drops.shutdown).
func (f *eventsFlusher) send(batch EventBatch) {
	// The batch's own credential when it carried one, else the pipeline's
	// configured key. Empty Token is the keys-file path.
	key := f.apiKey
	if batch.Token != "" {
		key = batch.Token
	}

	retries := 0
	// Limits the gateway named for this batch. They only spare a part already
	// known to be too big its round trip; they are forgotten with the batch,
	// so a limit raised on the server is picked up at once.
	maxBytes, maxEvents := 0, 0
	// Last in, first out, so the events go in order.
	pending := []batchPart{{events: batch.Events}}
	for len(pending) > 0 {
		part := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		n := len(part.events)

		if n > 1 && (maxEvents > 0 && n > maxEvents || maxBytes > 0 && encodedBatchLen(part.events) > maxBytes) {
			pending = append(pending, batchPart{events: part.events[n/2:]}, batchPart{events: part.events[:n/2]})
			continue
		}

		err := f.sendPart(part.events, key, &retries)
		var tooLarge *tooLargeErr
		switch {
		case err == nil:
		case errors.Is(err, context.Canceled):
			f.dropUnsent(part, pending, err, true)
			return
		case isRetryable(err):
			f.dropUnsent(part, pending, err, false)
			return
		case errors.As(err, &tooLarge):
			if tooLarge.maxBytes > 0 {
				maxBytes = tooLarge.maxBytes
			}
			if tooLarge.maxEvents > 0 {
				maxEvents = tooLarge.maxEvents
			}
			if n > 1 {
				pending = append(pending, batchPart{events: part.events[n/2:]}, batchPart{events: part.events[:n/2]})
				continue
			}
			if !part.stripped {
				if ev, ok := stripEventData(part.events[0]); ok {
					f.log.Warn("event too large for the gateway, sending it without its data",
						"bytes", len(part.events[0]), "err", err)
					pending = append(pending, batchPart{events: []json.RawMessage{ev}, stripped: true})
					continue
				}
			}
			f.stats.DropsTooLarge.Add(1)
			if f.pipelineStats != nil {
				f.pipelineStats.DropsTooLarge.Add(1)
			}
			f.log.Warn("event too large for the gateway even without its data, dropping it",
				"bytes", len(part.events[0]), "err", err)
		default:
			// Any other 4xx says this body is bad, not the batch's other parts.
			f.dropUnsent(part, nil, err, false)
		}
	}
}

// sendPart POSTs one body, retrying transient failures with backoff while the
// batch's budget (*retries, shared by all its parts) lasts. The error it
// returns is the last one: retryable when the budget ran out, or
// context.Canceled on shutdown.
func (f *eventsFlusher) sendPart(events []json.RawMessage, key string, retries *int) error {
	// Backoff base 250ms, doubling, capped at 5s; jitter scales by [0.5, 1.5)
	// to spread retries across instances.
	const baseBackoff = 250 * time.Millisecond
	const maxBackoff = 5 * time.Second

	body := encodeEventBatch(EventBatch{Events: events})
	for {
		err := postJSON(f.ctx, f.httpClient, f.url, key, body)
		if err == nil {
			now := time.Now().UnixMilli()
			f.stats.BatchesSent.Add(1)
			f.stats.EventsSent.Add(uint64(len(events)))
			f.stats.LastEventFlushMs.Store(now)
			if f.pipelineStats != nil {
				f.pipelineStats.BatchesSent.Add(1)
				f.pipelineStats.EventsSent.Add(uint64(len(events)))
				f.pipelineStats.LastEventFlushMs.Store(now)
			}
			f.log.Debug("events flush ok",
				"events", len(events),
				"bytes", len(body),
				"retries", *retries,
			)
			return nil
		}
		if !isRetryable(err) || *retries >= f.maxRetries {
			return err
		}
		d := min(baseBackoff<<*retries, maxBackoff)
		*retries++
		d = time.Duration(float64(d) * (0.5 + f.rng.Float64()))
		select {
		case <-time.After(d):
		case <-f.ctx.Done():
			return f.ctx.Err()
		}
	}
}

// dropUnsent counts a failed part, and the parts still waiting behind it, as
// dropped: drops.shutdown when the shutdown context cut the send short,
// drops.flush_failed otherwise. Splitting the two lets operators distinguish a
// wedged gateway from a hard shutdown.
func (f *eventsFlusher) dropUnsent(part batchPart, rest []batchPart, err error, cancelled bool) {
	n := len(part.events)
	for _, p := range rest {
		n += len(p.events)
	}
	if cancelled {
		f.stats.DropsShutdown.Add(uint64(n))
		if f.pipelineStats != nil {
			f.pipelineStats.DropsShutdown.Add(uint64(n))
		}
		f.log.Warn("events flush cancelled by shutdown, dropping batch", "events", n, "err", err)
		return
	}
	f.stats.DropsFlushFailed.Add(uint64(n))
	if f.pipelineStats != nil {
		f.pipelineStats.DropsFlushFailed.Add(uint64(n))
	}
	f.log.Warn("events flush failed, dropping batch", "events", n, "err", err)
}
