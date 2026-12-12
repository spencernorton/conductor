package stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlaceholderCooldownWindow(t *testing.T) {
	var nilCooldown *placeholderCooldown
	nilCooldown.mark("http://a", time.Now()) // must not panic
	if nilCooldown.active("http://a", time.Now()) {
		t.Fatal("nil cooldown must remember nothing")
	}

	c := newPlaceholderCooldown()
	t0 := time.Unix(1_000_000, 0)
	c.mark("http://a", t0)
	if !c.active("http://a", t0.Add(placeholderCooldownTTL-time.Nanosecond)) {
		t.Fatal("verdict forgotten inside the window")
	}
	if c.active("http://b", t0) {
		t.Fatal("verdict leaked to another URL")
	}
	if c.active("http://a", t0.Add(placeholderCooldownTTL)) {
		t.Fatal("verdict outlived the window")
	}
	c.mark("http://b", t0.Add(placeholderCooldownMemoryTTL))
	if _, ok := c.entries["http://a"]; ok {
		t.Fatal("expired entry not pruned")
	}
}

// One off-air channel, retried by its pump and then re-tuned by a second
// pump, must cost the provider one request, not one per attempt.
func TestPlaceholderCooldownSparesProviderAcrossRetriesAndRetunes(t *testing.T) {
	var hits atomic.Int32
	data := bytes.Repeat([]byte{0xaa}, int(minFinitePreflightBytes))
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "video/mp2t")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
	}))
	defer provider.Close()

	black := classificationResult{kind: classificationBlackPlaceholder, reason: "test_high_confidence"}
	shared := newPlaceholderCooldown()

	// runUntilFailures drives one pump that keeps retrying the same URL, the
	// way a channel whose every source is black holds on the slate.
	runUntilFailures := func(id string, cooldown *placeholderCooldown, want int32) {
		t.Helper()
		var failures atomic.Int32
		enough := make(chan struct{})
		s := NewStreamer(id, provider.URL, testLogger(), nil)
		s.classifier = &staticFiniteClassifier{result: black}
		s.placeholders = cooldown
		s.sourceStartupTimeout = 2 * time.Second
		s.OnUpstreamDown = func(_ context.Context, cause error) (string, bool, error) {
			if !errors.Is(cause, ErrPlaceholderMedia) {
				t.Errorf("cause = %v, want ErrPlaceholderMedia", cause)
			}
			if failures.Add(1) == want {
				close(enough)
			}
			return "", true, nil
		}
		_, unsubscribe := s.Subscribe("viewer")
		defer unsubscribe()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { s.Run(ctx); close(done) }()
		select {
		case <-enough:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: only %d placeholder failures", id, failures.Load())
		}
		cancel()
		<-done
	}

	runUntilFailures("first-tune", shared, 3)
	runUntilFailures("retune", shared, 2)
	if got := hits.Load(); got != 1 {
		t.Fatalf("provider requests = %d across 5 black attempts, want 1", got)
	}

	// Control: without the shared verdict every attempt reaches the provider.
	hits.Store(0)
	runUntilFailures("no-cooldown", nil, 3)
	if got := hits.Load(); got < 3 {
		t.Fatalf("control made %d provider requests, want >= 3", got)
	}
}

func TestPlaceholderCooldownBackoffAndClear(t *testing.T) {
	c := newPlaceholderCooldown()
	t0 := time.Unix(2_000_000, 0)
	url := "http://provider.example.test/live/1.ts"

	want := []time.Duration{
		placeholderCooldownTTL,
		4 * time.Minute,
		15 * time.Minute,
		placeholderCooldownMaxTTL,
		placeholderCooldownMaxTTL,
	}
	cur := t0
	for i, d := range want {
		c.mark(url, cur)
		if !c.active(url, cur.Add(d-time.Nanosecond)) {
			t.Fatalf("strike %d: inactive before %v", i+1, d)
		}
		if c.active(url, cur.Add(d)) {
			t.Fatalf("strike %d: still active at %v", i+1, d)
		}
		cur = cur.Add(d + time.Second)
	}

	c.clear(url)
	if c.active(url, cur) {
		t.Fatal("clear did not reset active cooldown")
	}
	c.mark(url, cur)
	if c.active(url, cur.Add(placeholderCooldownTTL)) {
		t.Fatal("clear did not reset backoff strike count back to initial TTL")
	}
}

func TestPlaceholderCooldownPreservedAcrossFailedNonPreflightStartup(t *testing.T) {
	var mode atomic.Int32
	blackBody := make([]byte, minFinitePreflightBytes+1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0:
			// Finite body classified as black placeholder.
			w.Header().Set("Content-Type", "video/mp2t")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(blackBody)))
			_, _ = w.Write(blackBody)
		case 1:
			// Chunked / unknown-length 200 with empty body (out-of-preflight branch).
			w.Header().Set("Content-Type", "video/mp2t")
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	classifier := &staticFiniteClassifier{result: classificationResult{
		kind:   classificationBlackPlaceholder,
		reason: "test_black",
	}}

	c := newPlaceholderCooldown()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Strike 1: black placeholder enters 1m cooldown.
	mode.Store(0)
	a1 := newUpstreamAttempt(context.Background(), srv.URL, "s1", logger, 5*time.Second)
	err := a1.open(srv.Client(), srv.URL, "test", classifier, c)
	a1.finish(err)
	if !errors.Is(err, ErrPlaceholderMedia) {
		t.Fatalf("attempt 1 err = %v, want ErrPlaceholderMedia", err)
	}
	if c.entries[srv.URL].strikes != 1 {
		t.Fatalf("after strike 1: strikes = %d, want 1", c.entries[srv.URL].strikes)
	}

	// Expire strike 1 window (keeping entry inside memory TTL), then return an
	// empty unknown-length 200 that never reaches markMediaReady.
	c.mu.Lock()
	e := c.entries[srv.URL]
	e.until = time.Now().Add(-time.Second)
	c.entries[srv.URL] = e
	c.mu.Unlock()

	mode.Store(1)
	a2 := newUpstreamAttempt(context.Background(), srv.URL, "s2", logger, 5*time.Second)
	if err := a2.open(srv.Client(), srv.URL, "test", classifier, c); err != nil {
		a2.finish(err)
		t.Fatalf("attempt 2 open err = %v, want nil", err)
	}
	a2.finish(io.EOF)
	if c.entries[srv.URL].strikes != 1 {
		t.Fatalf("failed non-preflight attempt erased strike count: got %d, want 1", c.entries[srv.URL].strikes)
	}

	// Strike 2: next black placeholder must escalate to the 4m window, not reset to 1m.
	mode.Store(0)
	a3 := newUpstreamAttempt(context.Background(), srv.URL, "s3", logger, 5*time.Second)
	err = a3.open(srv.Client(), srv.URL, "test", classifier, c)
	a3.finish(err)
	if !errors.Is(err, ErrPlaceholderMedia) {
		t.Fatalf("attempt 3 err = %v, want ErrPlaceholderMedia", err)
	}
	c.mu.Lock()
	entry := c.entries[srv.URL]
	c.mu.Unlock()
	if entry.strikes != 2 || entry.until.Sub(entry.lastSeen) != 4*time.Minute {
		t.Fatalf("after strike 2: strikes=%d window=%v, want strikes=2 window=4m", entry.strikes, entry.until.Sub(entry.lastSeen))
	}

	// Once a subsequent stream reaches markMediaReady, strikes are cleared.
	c.mu.Lock()
	e = c.entries[srv.URL]
	e.until = time.Now().Add(-time.Second)
	c.entries[srv.URL] = e
	c.mu.Unlock()

	mode.Store(1)
	a4 := newUpstreamAttempt(context.Background(), srv.URL, "s4", logger, 5*time.Second)
	if err := a4.open(srv.Client(), srv.URL, "test", classifier, c); err != nil {
		a4.finish(err)
		t.Fatalf("attempt 4 open err = %v, want nil", err)
	}
	if err := a4.markMediaReady(); err != nil {
		a4.finish(err)
		t.Fatalf("attempt 4 markMediaReady err = %v", err)
	}
	a4.finish(nil)
	if _, ok := c.entries[srv.URL]; ok {
		t.Fatal("markMediaReady did not clear placeholder cooldown entry")
	}
}
