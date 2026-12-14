package replay

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStore_BoundaryValidation(t *testing.T) {
	t.Parallel()

	if _, err := New(Config{MaxEntries: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("negative MaxEntries err = %v, want ErrInvalidConfig", err)
	}
	if _, err := New(Config{TTL: -time.Second}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("negative TTL err = %v, want ErrInvalidConfig", err)
	}

	st, err := New(Config{})
	if err != nil {
		t.Fatalf("New default: %v", err)
	}
	if _, err := st.ClaimOrWait(context.Background(), "   "); !errors.Is(err, ErrEmptyCallID) {
		t.Fatalf("empty callID err = %v, want ErrEmptyCallID", err)
	}
	if err := st.Complete("", StoredResponse{}); !errors.Is(err, ErrEmptyCallID) {
		t.Fatalf("Complete empty err = %v, want ErrEmptyCallID", err)
	}
	if err := st.Complete("missing", StoredResponse{}); !errors.Is(err, ErrCallNotFound) {
		t.Fatalf("Complete missing err = %v, want ErrCallNotFound", err)
	}
	if err := st.Fail("missing", 502, "boom"); !errors.Is(err, ErrCallNotFound) {
		t.Fatalf("Fail missing err = %v, want ErrCallNotFound", err)
	}
}

func TestStore_ClaimWaitCompleteHitAndZeroDuplicateUpstream(t *testing.T) {
	t.Parallel()

	st, err := New(Config{MaxEntries: 16, TTL: time.Minute})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	const callID = "sess-1:1:1"
	const goroutines = 12

	var upstreamCalls atomic.Int32
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]ClaimResult, goroutines)
	errs := make([]error, goroutines)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			res, err := st.ClaimOrWait(context.Background(), callID)
			if err != nil {
				errs[idx] = err
				return
			}
			if res.Owned {
				upstreamCalls.Add(1)
				time.Sleep(25 * time.Millisecond)
				hdr := http.Header{"X-Upstream": []string{"ok"}}
				if err := st.Complete(callID, StoredResponse{
					StatusCode:  http.StatusOK,
					ContentType: "application/json",
					Headers:     hdr,
					Body:        []byte(`{"choices":[{"message":{"content":"hello"}}]}`),
				}); err != nil {
					errs[idx] = err
					return
				}
				// Mutate caller slice/header after Complete to verify deep copy.
				hdr.Set("X-Upstream", "mutated")
			}
			results[idx] = res
		}(i)
	}

	close(startCh)
	wg.Wait()

	if got := upstreamCalls.Load(); got != 1 {
		t.Fatalf("upstream calls = %d, want 1 (zero duplicate LLM calls)", got)
	}

	owners := 0
	waiters := 0
	for i := 0; i < goroutines; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d err: %v", i, errs[i])
		}
		if results[i].Owned {
			owners++
			continue
		}
		waiters++
		if results[i].Status != StatusReady {
			t.Fatalf("waiter %d status = %q, want ready", i, results[i].Status)
		}
		if results[i].Response.StatusCode != http.StatusOK {
			t.Fatalf("waiter %d HTTP status = %d, want 200", i, results[i].Response.StatusCode)
		}
		if got := results[i].Response.Headers.Get("X-Upstream"); got != "ok" {
			t.Fatalf("waiter %d header X-Upstream = %q, want ok", i, got)
		}
		if string(results[i].Response.Body) != `{"choices":[{"message":{"content":"hello"}}]}` {
			t.Fatalf("waiter %d body mismatch: %s", i, results[i].Response.Body)
		}
	}
	if owners != 1 || waiters != goroutines-1 {
		t.Fatalf("owners=%d waiters=%d, want 1 and %d", owners, waiters, goroutines-1)
	}

	// Subsequent retry hits cache immediately with Owned=false and 0 duplicate calls.
	hit, err := st.ClaimOrWait(context.Background(), callID)
	if err != nil {
		t.Fatalf("post-complete ClaimOrWait: %v", err)
	}
	if hit.Owned || hit.Status != StatusReady || hit.Response.StatusCode != http.StatusOK {
		t.Fatalf("unexpected hit result: %+v", hit)
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("upstream calls changed to %d after cache hit", upstreamCalls.Load())
	}
}

func TestStore_WaitContextCancellationAndFailStatus(t *testing.T) {
	t.Parallel()

	st, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	claim, err := st.ClaimOrWait(context.Background(), "call-fail")
	if err != nil || !claim.Owned {
		t.Fatalf("initial claim = %+v, %v", claim, err)
	}

	// Waiter with short timeout unblocks cleanly when ctx expires.
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := st.ClaimOrWait(shortCtx, "call-fail"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiter timeout err = %v, want DeadlineExceeded", err)
	}

	// Failing with 504 propagates cleanly to subsequent retries.
	if err := st.Fail("call-fail", http.StatusGatewayTimeout, "upstream deadline"); err != nil {
		t.Fatalf("Fail: %v", err)
	}
	// Idempotent second settle does not overwrite first failure.
	if err := st.Complete("call-fail", StoredResponse{StatusCode: http.StatusOK}); err != nil {
		t.Fatalf("idempotent Complete after Fail: %v", err)
	}

	res, err := st.ClaimOrWait(context.Background(), "call-fail")
	if err != nil {
		t.Fatalf("ClaimOrWait after Fail: %v", err)
	}
	if res.Owned || res.Status != StatusFailed || res.Response.StatusCode != http.StatusGatewayTimeout || res.Response.ErrorMsg != "upstream deadline" {
		t.Fatalf("unexpected failed result: %+v", res)
	}
}

func TestStore_BoundedEvictionAndTTLExpiration(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	cur := time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}
	advance := func(d time.Duration) {
		mu.Lock()
		cur = cur.Add(d)
		mu.Unlock()
	}

	st, err := New(Config{
		MaxEntries: 2,
		TTL:        5 * time.Minute,
		Now:        nowFn,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Fill capacity with 2 pending entries -> 3rd claim returns ErrStoreFull.
	if c, err := st.ClaimOrWait(context.Background(), "p1"); err != nil || !c.Owned {
		t.Fatalf("claim p1: %+v, %v", c, err)
	}
	if c, err := st.ClaimOrWait(context.Background(), "p2"); err != nil || !c.Owned {
		t.Fatalf("claim p2: %+v, %v", c, err)
	}
	if _, err := st.ClaimOrWait(context.Background(), "p3"); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("claim p3 while full pending err = %v, want ErrStoreFull", err)
	}

	// Complete p1 -> p3 can now evict oldest settled entry (p1) while preserving pending p2.
	if err := st.Complete("p1", StoredResponse{StatusCode: http.StatusOK, Body: []byte("one")}); err != nil {
		t.Fatalf("Complete p1: %v", err)
	}
	advance(time.Second)
	if c, err := st.ClaimOrWait(context.Background(), "p3"); err != nil || !c.Owned {
		t.Fatalf("claim p3 after p1 settled: %+v, %v", c, err)
	}
	if _, _, ok := st.Lookup("p1"); ok {
		t.Fatal("expected p1 to be evicted when capacity reached")
	}
	if st.Size() != 2 {
		t.Fatalf("Size() = %d, want 2", st.Size())
	}

	// Complete p3, leave p2 pending, advance past TTL -> only p3 expires; pending p2 survives.
	if err := st.Complete("p3", StoredResponse{StatusCode: http.StatusOK, Body: []byte("three")}); err != nil {
		t.Fatalf("Complete p3: %v", err)
	}
	advance(6 * time.Minute)
	if evicted := st.EvictExpired(); evicted != 1 {
		t.Fatalf("EvictExpired = %d, want 1", evicted)
	}
	if status, _, ok := st.Lookup("p2"); !ok || status != StatusPending {
		t.Fatalf("expected pending p2 to survive TTL eviction, got ok=%v status=%q", ok, status)
	}
	// p3 can be reclaimed cleanly after TTL expiration.
	if c, err := st.ClaimOrWait(context.Background(), "p3"); err != nil || !c.Owned {
		t.Fatalf("re-claim expired p3 = %+v, %v", c, err)
	}
}

func TestStore_ReleaseNoNegativeCaching_MaxBytes_AndScopeKey(t *testing.T) {
	t.Parallel()

	// ScopeKey isolates session, atespace, callID, and body digest.
	k1 := ScopeKey("sess-a", "ns1", "call-1", []byte(`{"prompt":"one"}`))
	k2 := ScopeKey("sess-b", "ns1", "call-1", []byte(`{"prompt":"one"}`))
	k3 := ScopeKey("sess-a", "ns2", "call-1", []byte(`{"prompt":"one"}`))
	k4 := ScopeKey("sess-a", "ns1", "call-1", []byte(`{"prompt":"two"}`))
	if k1 == k2 || k1 == k3 || k1 == k4 {
		t.Fatalf("ScopeKey failed isolation: k1=%q k2=%q k3=%q k4=%q", k1, k2, k3, k4)
	}

	// Negative MaxBytes rejected at boundary.
	if _, err := New(Config{MaxBytes: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("negative MaxBytes err = %v, want ErrInvalidConfig", err)
	}

	st, err := New(Config{MaxEntries: 10, MaxBytes: 100, TTL: time.Minute})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Release wakes concurrent waiter with error AND removes slot so next retry owns it cleanly.
	claim, err := st.ClaimOrWait(context.Background(), "rel-key")
	if err != nil || !claim.Owned {
		t.Fatalf("initial claim: %+v, %v", claim, err)
	}
	waitDone := make(chan error, 1)
	go func() {
		_, wErr := st.ClaimOrWait(context.Background(), "rel-key")
		waitDone <- wErr
	}()
	time.Sleep(15 * time.Millisecond)
	st.Release("rel-key", http.StatusTooManyRequests, "rate limited", ErrCallReleased)

	if wErr := <-waitDone; !errors.Is(wErr, ErrCallReleased) {
		t.Fatalf("waiter after Release err = %v, want ErrCallReleased", wErr)
	}
	if st.Size() != 0 {
		t.Fatalf("Size after Release = %d, want 0 (no negative caching)", st.Size())
	}
	reclaim, err := st.ClaimOrWait(context.Background(), "rel-key")
	if err != nil || !reclaim.Owned {
		t.Fatalf("reclaim after Release = %+v, %v; want Owned=true", reclaim, err)
	}
	_ = st.Complete("rel-key", StoredResponse{StatusCode: http.StatusOK, Body: make([]byte, 60)})

	// Second 60-byte entry evicts the first to stay <= MaxBytes (100).
	c2, err := st.ClaimOrWait(context.Background(), "k-two")
	if err != nil || !c2.Owned {
		t.Fatalf("claim k-two: %+v, %v", c2, err)
	}
	_ = st.Complete("k-two", StoredResponse{StatusCode: http.StatusOK, Body: make([]byte, 60)})
	if st.TotalBytes() > 100 {
		t.Fatalf("TotalBytes = %d, exceeded MaxBytes 100", st.TotalBytes())
	}
	if _, _, ok := st.Lookup("rel-key"); ok {
		t.Fatal("expected rel-key to be evicted to honor MaxBytes")
	}

	// Oversized entry (> MaxBytes) still delivers to active waiters without being retained.
	cBig, err := st.ClaimOrWait(context.Background(), "k-big")
	if err != nil || !cBig.Owned {
		t.Fatalf("claim k-big: %+v, %v", cBig, err)
	}
	bigWait := make(chan ClaimResult, 1)
	go func() {
		res, _ := st.ClaimOrWait(context.Background(), "k-big")
		bigWait <- res
	}()
	time.Sleep(15 * time.Millisecond)
	_ = st.Complete("k-big", StoredResponse{StatusCode: http.StatusOK, Body: make([]byte, 150)})
	gotBig := <-bigWait
	if gotBig.Status != StatusReady || len(gotBig.Response.Body) != 150 {
		t.Fatalf("waiter did not receive oversized response: %+v", gotBig)
	}
	if _, _, ok := st.Lookup("k-big"); ok {
		t.Fatal("oversized entry must not remain cached in store")
	}
	if st.TotalBytes() > 100 {
		t.Fatalf("TotalBytes = %d after oversized complete, exceeded MaxBytes 100", st.TotalBytes())
	}
}
