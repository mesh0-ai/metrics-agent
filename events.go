package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"
)

// DefaultMaxEventBytes is the default per-datagram size ceiling for a JSON
// event. Operators can override via MESH0_MAX_EVENT_BYTES; anything larger
// than the configured value is dropped (drops.oversize). 1 MB is sized for
// typical traces plus modest log lines; outliers should still chunk.
const DefaultMaxEventBytes = 1 * 1024 * 1024

// MinMaxEventBytes / MaxMaxEventBytes bound the configurable knob. The lower
// bound keeps validateEvent meaningful; the upper bound caps worst-case
// queue memory at MESH0_QUEUE_SIZE * MaxMaxEventBytes.
const (
	MinMaxEventBytes = 1024
	MaxMaxEventBytes = 16 * 1024 * 1024
)

// MaxEventsPerBatch is mesh0's default ceiling (a deployment can set its own;
// the flusher splits a batch refused for it). The configurable
// MESH0_MAX_BATCH must not exceed this.
const MaxEventsPerBatch = 5000

// MaxBatchBytes bounds a batch before the first attempt. The batcher will
// pre-flush if appending the next event would push us past this. With
// max_event_bytes near MaxBatchBytes batches degrade to one event each
// (expected, not a bug).
//
// It is NOT the server's limit, which is set per deployment
// (MAX_JSON_BODY_BYTES) and can be lower: the flusher splits a batch the
// gateway answers 413 to, whatever the limit is.
const MaxBatchBytes = 10 * 1024 * 1024

// rawDatagram is one UDS-DGRAM payload destined for the JSON event path. The bytes
// are owned by this struct (already copied off the listener's pooled read
// buffer) — receivers can keep them.
//
// project is stamped by the routing layer's dispatch (after _project extraction)
// so the demuxer goroutine can route the datagram to its pipeline without
// re-parsing. An empty project means the datagram routes to DefaultProject.
type rawDatagram struct {
	bytes   []byte
	at      time.Time
	project string
	// token is the per-datagram credential recovered from `_token`, empty
	// when the datagram carried none. Deployments that publish a keys file
	// leave this empty and authenticate from the pipeline's configured key.
	token string
}

// EventBatch is the unit handed to the events flusher. The Events slice is a
// list of pre-validated json.RawMessage blobs that will be reassembled as
// `{"events":[...]}` on the wire.
type EventBatch struct {
	Events    []json.RawMessage
	StartedAt time.Time
	// Token authorizes THIS batch, when its datagrams carried one. Empty
	// means "use the flusher's configured key" — the keys-file path.
	//
	// 🛑 THE CREDENTIAL TRAVELS WITH THE EVENTS IT AUTHORIZES, rather than
	// being read off the pipeline at POST time. A pipeline's token rotates
	// (~every 10 minutes for a Xano instance), and a batch assembled before
	// a rotation but flushed after it would otherwise be sent under a
	// credential minted for a different moment. Both are valid for the same
	// project, so this is not a correctness bug today — but it makes the
	// batch self-describing, which is what lets a retry hours later still
	// carry the credential that was current when the events were accepted.
	Token string
}

type validateReason int

const (
	validateOK validateReason = iota
	validateOversize
	validateParseError
)

// validateEvent does structural validation only: must be a JSON object, must
// fit under maxBytes. Stamps a timestamp if absent. Returns the
// (possibly-rewritten) event bytes and a reason code; on validateOK the
// returned slice is non-nil and ready to append to a batch.
func validateEvent(b []byte, maxBytes int) (json.RawMessage, validateReason) {
	if len(b) > maxBytes {
		return nil, validateOversize
	}
	if len(b) == 0 {
		return nil, validateParseError
	}
	start := 0
	for start < len(b) && isJSONSpace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isJSONSpace(b[end-1]) {
		end--
	}
	if end-start < 2 || b[start] != '{' || b[end-1] != '}' {
		return nil, validateParseError
	}
	trimmed := b[start:end]
	if !json.Valid(trimmed) {
		return nil, validateParseError
	}
	if !hasTopLevelKey(trimmed, "timestamp") {
		ts, err := json.Marshal(time.Now().UTC().Format(time.RFC3339Nano))
		if err == nil {
			trimmed = injectTopLevelField(trimmed, `"timestamp":`, ts)
		}
	}
	return json.RawMessage(trimmed), validateOK
}

func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

// hasTopLevelKey decodes the object with json.Decoder so we correctly skip
// nested objects and strings.
func hasTopLevelKey(b []byte, key string) bool {
	dec := json.NewDecoder(bytes.NewReader(b))
	tok, err := dec.Token()
	if err != nil {
		return false
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return false
	}
	for dec.More() {
		k, err := dec.Token()
		if err != nil {
			return false
		}
		if ks, ok := k.(string); ok && ks == key {
			return true
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return false
		}
	}
	return false
}

// injectTopLevelField inserts `<keyColon><value>` as the first member of the
// object. Caller guarantees obj starts with '{' and ends with '}'.
func injectTopLevelField(obj []byte, keyColon string, value []byte) []byte {
	out := make([]byte, 0, len(obj)+len(keyColon)+len(value)+2)
	out = append(out, '{')
	out = append(out, keyColon...)
	out = append(out, value...)
	inner := bytes.TrimSpace(obj[1 : len(obj)-1])
	if len(inner) > 0 {
		out = append(out, ',')
		out = append(out, inner...)
	}
	out = append(out, '}')
	return out
}

// eventsBatcher owns a single in-flight batch. Goroutine-affine: only run()
// touches Events. Flush triggers: size cap, byte cap, or window timeout
// since the first queued event in the current batch.
type eventsBatcher struct {
	in            <-chan rawDatagram
	out           chan<- EventBatch
	stats         *selfStats
	pipelineStats *pipelineStats // optional; nil when not multi-tenant routed
	log           *slog.Logger
	maxEvents     int
	maxEventBytes int
	window        time.Duration
	// ctx is checked when sending a batch downstream so a wedged flusher
	// cannot deadlock the shutdown drain. nil is treated as never-cancelled.
	ctx context.Context

	cur       []json.RawMessage
	curBytes  int
	curToken  string
	firstSeen time.Time
}

func newEventsBatcher(in <-chan rawDatagram, out chan<- EventBatch, stats *selfStats, log *slog.Logger, maxEvents, maxEventBytes int, window time.Duration) *eventsBatcher {
	if maxEvents <= 0 || maxEvents > MaxEventsPerBatch {
		maxEvents = MaxEventsPerBatch
	}
	if maxEventBytes <= 0 {
		maxEventBytes = DefaultMaxEventBytes
	}
	if window <= 0 {
		window = 200 * time.Millisecond
	}
	return &eventsBatcher{
		in:            in,
		out:           out,
		stats:         stats,
		log:           log,
		maxEvents:     maxEvents,
		maxEventBytes: maxEventBytes,
		window:        window,
	}
}

func (b *eventsBatcher) run() {
	var timer *time.Timer
	var timerC <-chan time.Time

	armTimer := func(d time.Duration) {
		if d <= 0 {
			d = time.Microsecond
		}
		if timer == nil {
			timer = time.NewTimer(d)
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(d)
		}
		timerC = timer.C
	}
	disarmTimer := func() {
		timerC = nil
		if timer != nil && !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}

	for {
		select {
		case dg, ok := <-b.in:
			if !ok {
				b.flush()
				return
			}
			ev, reason := validateEvent(dg.bytes, b.maxEventBytes)
			switch reason {
			case validateOversize:
				b.stats.DropsOversize.Add(1)
				if b.pipelineStats != nil {
					b.pipelineStats.DropsOversize.Add(1)
				}
				continue
			case validateParseError:
				b.stats.DropsParseError.Add(1)
				if b.pipelineStats != nil {
					b.pipelineStats.DropsParseError.Add(1)
				}
				continue
			}
			if b.pipelineStats != nil {
				b.pipelineStats.EventsReceived.Add(1)
			}
			if len(b.cur) > 0 && b.curBytes+len(ev)+1 > MaxBatchBytes {
				b.flush()
				disarmTimer()
			}
			if len(b.cur) == 0 {
				b.firstSeen = dg.at
				armTimer(b.window)
			}
			b.cur = append(b.cur, ev)
			b.curBytes += len(ev) + 1 // comma between elements
			// Last-wins. A rotation mid-batch leaves the batch carrying the
			// FRESHER credential, which is the one with more remaining life
			// against the gateway's clock — the direction that matters when
			// the flusher retries with backoff.
			if dg.token != "" {
				b.curToken = dg.token
			}
			if len(b.cur) >= b.maxEvents {
				b.flush()
				disarmTimer()
			}
		case <-timerC:
			b.flush()
			disarmTimer()
		}
	}
}

func (b *eventsBatcher) flush() {
	if len(b.cur) == 0 {
		return
	}
	batch := EventBatch{Events: b.cur, StartedAt: b.firstSeen, Token: b.curToken}
	b.cur = nil
	b.curBytes = 0
	b.curToken = ""
	b.firstSeen = time.Time{}
	if b.ctx == nil {
		b.out <- batch
		return
	}
	select {
	case b.out <- batch:
	case <-b.ctx.Done():
		// Flusher is gone or the grace timer fired during a wedged POST.
		// Account for the dropped events instead of blocking forever.
		b.stats.DropsShutdown.Add(uint64(len(batch.Events)))
		if b.pipelineStats != nil {
			b.pipelineStats.DropsShutdown.Add(uint64(len(batch.Events)))
		}
		b.log.Warn("batcher abandoning batch on shutdown",
			"events", len(batch.Events))
	}
}

// encodeEventBatch concatenates the wrapping object without re-marshalling
// the events. Reuses a pooled buffer.
var (
	eventsPrefix = []byte(`{"events":[`)
	eventsSuffix = []byte(`]}`)
	encBufPool   = sync.Pool{New: func() any { return new(bytes.Buffer) }}
)

func encodeEventBatch(batch EventBatch) []byte {
	buf := encBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer encBufPool.Put(buf)
	buf.Write(eventsPrefix)
	for i, ev := range batch.Events {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(ev)
	}
	buf.Write(eventsSuffix)
	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	return out
}

// encodedBatchLen is len(encodeEventBatch(...)) without encoding.
func encodedBatchLen(events []json.RawMessage) int {
	n := len(eventsPrefix) + len(eventsSuffix) + max(len(events)-1, 0)
	for _, ev := range events {
		n += len(ev)
	}
	return n
}

// stripEventData returns the event without its top-level `data` and with
// `attributes.payload_dropped: true`, the marker Xano's own emitter leaves when
// it drops a payload, so a reader sees that there was one. Every other member
// keeps its value. ok is false when there is no `data` to give up, or when
// `attributes` is not an object and cannot carry the marker.
func stripEventData(ev json.RawMessage) (json.RawMessage, bool) {
	var event, attrs map[string]json.RawMessage
	if err := json.Unmarshal(ev, &event); err != nil {
		return nil, false
	}
	if _, has := event["data"]; !has {
		return nil, false
	}
	if raw, has := event["attributes"]; has {
		if err := json.Unmarshal(raw, &attrs); err != nil {
			return nil, false
		}
	}
	if attrs == nil {
		attrs = map[string]json.RawMessage{}
	}
	attrs["payload_dropped"] = json.RawMessage("true")
	raw, err := json.Marshal(attrs)
	if err != nil {
		return nil, false
	}
	delete(event, "data")
	event["attributes"] = raw
	out, err := json.Marshal(event)
	return out, err == nil
}
