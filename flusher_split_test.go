package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// limitGateway answers POST /v1/events the way mesh0 does: 413 past maxBytes
// or maxEvents, else 200, keeping what it accepted. bare makes the 413 a
// proxy's, with no limits in its body. fail, when set, may answer a request
// that fits with another status first.
type limitGateway struct {
	*httptest.Server
	maxBytes, maxEvents int
	bare                bool
	fail                func(events []map[string]any) int

	mu       sync.Mutex
	requests int
	refused  int
	tokens   map[string]bool
	accepted []map[string]any
}

func newLimitGateway(t *testing.T, maxBytes, maxEvents int) *limitGateway {
	t.Helper()
	g := &limitGateway{maxBytes: maxBytes, maxEvents: maxEvents, tokens: map[string]bool{}}
	g.Server = httptest.NewServer(g)
	t.Cleanup(g.Close)
	return g
}

func (g *limitGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.requests++
	g.tokens[r.Header.Get("Authorization")] = true
	tooLarge := func(body string) {
		g.refused++
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		if g.bare {
			body = "<html>413 Request Entity Too Large</html>"
		}
		_, _ = io.WriteString(w, body)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(g.maxBytes)))
	if err != nil {
		tooLarge(fmt.Sprintf(`{"error":"payload_too_large","max_bytes":%d}`, g.maxBytes))
		return
	}
	var p struct {
		Events []map[string]any `json:"events"`
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.UseNumber()
	if err := dec.Decode(&p); err != nil || len(p.Events) == 0 {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	if len(p.Events) > g.maxEvents {
		tooLarge(fmt.Sprintf(`{"error":"payload_too_large","reason":"events_array_too_large","max_events":%d}`, g.maxEvents))
		return
	}
	if g.fail != nil {
		if status := g.fail(p.Events); status != 0 {
			w.WriteHeader(status)
			return
		}
	}
	g.accepted = append(g.accepted, p.Events...)
	_, _ = fmt.Fprintf(w, `{"accepted":%d}`, len(p.Events))
}

// ids are the accepted events' ids, in arrival order.
func (g *limitGateway) ids() []string {
	out := []string{}
	for _, ev := range g.accepted {
		out = append(out, ev["event_id"].(string))
	}
	return out
}

func wantIDs(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprint(i)
	}
	return out
}

// sizedBatch is n events of about size bytes each, almost all of it `data`.
func sizedBatch(n, size int) EventBatch {
	evs := make([]json.RawMessage, n)
	for i := range evs {
		evs[i] = json.RawMessage(fmt.Sprintf(`{"timestamp":1,"event_id":"%d","attributes":{"n":%d},"data":{"input":"%s"}}`,
			i, i, strings.Repeat("x", size)))
	}
	return EventBatch{Events: evs, StartedAt: time.Now(), Token: "batch-token"}
}

// newSplitFlusher is a routed flusher (pipelineStats set), whose own key must
// never be used for a batch carrying a token.
func newSplitFlusher(t *testing.T, url string, maxRetries int) *eventsFlusher {
	t.Helper()
	f, _ := newTestEventsFlusher(t, url, maxRetries)
	f.pipelineStats = newPipelineStats()
	return f
}

// checkCounts compares the process-wide and the per-project counters.
func checkCounts(t *testing.T, f *eventsFlusher, sent, tooLarge, failed, shutdown uint64) {
	t.Helper()
	want := [4]uint64{sent, tooLarge, failed, shutdown}
	s, p := f.stats.snapshot(), f.pipelineStats.snapshot()
	if got := [4]uint64{s.EventsSent, s.EventsDropped.TooLarge, s.EventsDropped.FlushFailed, s.EventsDropped.Shutdown}; got != want {
		t.Errorf("process {sent too_large flush_failed shutdown} = %v, want %v", got, want)
	}
	if got := [4]uint64{p.EventsSent, p.EventsDropped.TooLarge, p.EventsDropped.FlushFailed, p.EventsDropped.Shutdown}; got != want {
		t.Errorf("project {sent too_large flush_failed shutdown} = %v, want %v", got, want)
	}
}

func TestSplitDeliversEveryEventOnce(t *testing.T) {
	for _, tc := range []struct {
		name                string
		maxBytes, maxEvents int
		bare                bool
		refused             int
	}{
		// ~1 KB events, 100 of them. With the limit named, one refusal is
		// enough; without it, the batch is halved until a half gets through:
		// 100, 50+50, then each 25 is over 20 KB: 1+2+4 refusals.
		{"body limit named", 20_000, 5000, false, 1},
		{"events limit named", 1 << 20, 10, false, 1},
		{"a proxy's 413 names nothing", 20_000, 5000, true, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLimitGateway(t, tc.maxBytes, tc.maxEvents)
			g.bare = tc.bare
			f := newSplitFlusher(t, g.URL, 0) // no retries: a split must not need one
			f.send(sizedBatch(100, 1000))

			if got := g.ids(); !reflect.DeepEqual(got, wantIDs(100)) {
				t.Errorf("accepted %d events %v, want 0..99 once each in order", len(got), got)
			}
			for _, ev := range g.accepted {
				if ev["data"] == nil || ev["attributes"].(map[string]any)["payload_dropped"] != nil {
					t.Fatalf("event %v lost its data", ev["event_id"])
				}
			}
			if g.refused != tc.refused {
				t.Errorf("%d refusals, want %d", g.refused, tc.refused)
			}
			if len(g.tokens) != 1 || !g.tokens["Bearer batch-token"] {
				t.Errorf("credentials used: %v, want the batch's own on every part", g.tokens)
			}
			checkCounts(t, f, 100, 0, 0, 0)
			if got, want := f.stats.BatchesSent.Load(), uint64(g.requests-g.refused); got != want {
				t.Errorf("batches_sent %d, want %d (one per accepted POST)", got, want)
			}
		})
	}
}

// Both limits bind, and the answer that names one says nothing of the other:
// 50 tiny events (too many), then 50 of 3 KB (too big, seven of them).
func TestSplitRemembersBothLimits(t *testing.T) {
	g := newLimitGateway(t, 20_000, 10)
	f := newSplitFlusher(t, g.URL, 0)
	b := sizedBatch(100, 3000)
	copy(b.Events, sizedBatch(50, 1).Events)
	f.send(b)
	if got := g.ids(); !reflect.DeepEqual(got, wantIDs(100)) {
		t.Errorf("accepted %v, want 0..99 once each in order", got)
	}
	if g.refused != 2 {
		t.Errorf("%d refusals, want one per limit", g.refused)
	}
}

func TestSplitLoneEventLosesItsData(t *testing.T) {
	g := newLimitGateway(t, 2000, 5000)
	f := newSplitFlusher(t, g.URL, 0)
	b := sizedBatch(3, 100)
	b.Events[1] = json.RawMessage(`{"timestamp":1,"event_id":"1","trace_id":"<t>","attributes":{"id":12345678901234567890,"input_size":5000},"data":{"input":"` +
		strings.Repeat("x", 5000) + `"}}`)
	f.send(b)

	if got := g.ids(); !reflect.DeepEqual(got, wantIDs(3)) {
		t.Fatalf("accepted %v, want all three", got)
	}
	want := map[string]any{
		"timestamp": json.Number("1"), "event_id": "1", "trace_id": "<t>",
		"attributes": map[string]any{"id": json.Number("12345678901234567890"), "input_size": json.Number("5000"), "payload_dropped": true},
	}
	if !reflect.DeepEqual(g.accepted[1], want) {
		t.Errorf("event sent without its data:\n got %v\nwant %v", g.accepted[1], want)
	}
	if g.accepted[0]["data"] == nil || g.accepted[2]["data"] == nil {
		t.Error("an event that fits keeps its data")
	}
	checkCounts(t, f, 3, 0, 0, 0)
}

func TestSplitDropsOnlyTheEventThatCannotFit(t *testing.T) {
	big := strings.Repeat("x", 5000)
	for _, tc := range []struct {
		name, event string
		requests    int // for the event alone: with data, then without
	}{
		{"attributes alone are too large", `{"event_id":"1","attributes":{"a":"` + big + `"},"data":{"k":1}}`, 2},
		{"no data to give up", `{"event_id":"1","attributes":{"a":"` + big + `"}}`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLimitGateway(t, 2000, 5000)
			f := newSplitFlusher(t, g.URL, 0)
			f.send(EventBatch{Events: []json.RawMessage{json.RawMessage(tc.event)}, Token: "batch-token"})
			if g.requests != tc.requests {
				t.Errorf("%d requests, want %d", g.requests, tc.requests)
			}
			checkCounts(t, f, 0, 1, 0, 0)

			b := sizedBatch(3, 100)
			b.Events[1] = json.RawMessage(tc.event)
			f.send(b)
			if got := g.ids(); !reflect.DeepEqual(got, []string{"0", "2"}) {
				t.Errorf("accepted %v, want the neighbours 0 and 2", got)
			}
			checkCounts(t, f, 2, 2, 0, 0)
		})
	}
}

// has reports whether the request carries the event with this id.
func has(events []map[string]any, id string) bool {
	for _, ev := range events {
		if ev["event_id"] == id {
			return true
		}
	}
	return false
}

func TestSplitRetriesOnlyTheFailedPart(t *testing.T) {
	g := newLimitGateway(t, 1<<20, 2) // four events: two parts
	failures := 0
	g.fail = func(events []map[string]any) int {
		if has(events, "2") && failures == 0 {
			failures++
			return http.StatusServiceUnavailable
		}
		return 0
	}
	f := newSplitFlusher(t, g.URL, 1)
	f.send(sizedBatch(4, 10))
	if got := g.ids(); !reflect.DeepEqual(got, wantIDs(4)) {
		t.Errorf("accepted %v, want each event once", got)
	}
	checkCounts(t, f, 4, 0, 0, 0)
}

func TestSplitPartsShareOneRetryBudget(t *testing.T) {
	g := newLimitGateway(t, 1<<20, 2) // eight events: four parts
	firstTried := false
	g.fail = func(events []map[string]any) int {
		if has(events, "0") && firstTried {
			return 0
		}
		firstTried = true
		return http.StatusServiceUnavailable
	}
	f := newSplitFlusher(t, g.URL, 1)
	f.send(sizedBatch(8, 10))
	// The refused whole (the split names its limit), the first part twice (the
	// batch's one retry), then the second part once: it gets no retry of its
	// own, and the last two parts are not tried at all.
	if g.requests != 4 {
		t.Errorf("%d requests, want 4", g.requests)
	}
	if got := g.ids(); !reflect.DeepEqual(got, wantIDs(2)) {
		t.Errorf("accepted %v, want the first part once", got)
	}
	checkCounts(t, f, 2, 0, 6, 0)
}

func TestSplitBadRequestDropsOnlyItsPart(t *testing.T) {
	g := newLimitGateway(t, 1<<20, 2)
	g.fail = func(events []map[string]any) int {
		if has(events, "1") {
			return http.StatusBadRequest
		}
		return 0
	}
	f := newSplitFlusher(t, g.URL, 4)
	f.send(sizedBatch(6, 10))
	// Six halve to three and three, then each to one and two.
	if got := g.ids(); !reflect.DeepEqual(got, []string{"0", "3", "4", "5"}) {
		t.Errorf("accepted %v, want every part but the bad one", got)
	}
	checkCounts(t, f, 4, 0, 2, 0)
}

func TestSplitShutdownCountsEveryUnsentPart(t *testing.T) {
	g := newLimitGateway(t, 1<<20, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g.fail = func(events []map[string]any) int {
		if has(events, "2") {
			cancel()
			return http.StatusServiceUnavailable
		}
		return 0
	}
	f := newSplitFlusher(t, g.URL, 4)
	f.ctx = ctx
	f.send(sizedBatch(8, 10))
	checkCounts(t, f, 2, 0, 0, 6)
}

func TestStripEventData(t *testing.T) {
	for _, tc := range []struct{ name, in, want string }{
		{"no attributes", `{"event_id":"1","data":[1]}`, `{"attributes":{"payload_dropped":true},"event_id":"1"}`},
		{"null attributes", `{"attributes":null,"data":[1]}`, `{"attributes":{"payload_dropped":true}}`},
		{"attributes not an object", `{"attributes":[1],"data":[1]}`, ``},
		{"no data", `{"attributes":{"a":1}}`, ``},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := stripEventData(json.RawMessage(tc.in))
			if string(got) != tc.want || ok != (tc.want != "") {
				t.Errorf("got %s %v, want %s", got, ok, tc.want)
			}
		})
	}
}

func TestEncodedBatchLen(t *testing.T) {
	for n := 1; n < 4; n++ {
		b := sizedBatch(n, 7)
		if got, want := encodedBatchLen(b.Events), len(encodeEventBatch(b)); got != want {
			t.Errorf("%d events: %d, want %d", n, got, want)
		}
	}
}
