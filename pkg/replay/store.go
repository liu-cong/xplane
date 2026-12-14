// Package replay implements a bounded, TTL-evicting, single-flight idempotency
// store keyed by scoped X-Agent-Call-Id keys for Topology 1 mid-LLM
// suspend/replay.
package replay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Default Store bounds.
const (
	DefaultMaxEntries = 4096
	DefaultMaxBytes   = 64 << 20 // 64 MiB total cached payload budget
	DefaultTTL        = 10 * time.Minute
)

// Sentinel errors returned by Store at system boundaries.
var (
	ErrEmptyCallID   = errors.New("replay: X-Agent-Call-Id must not be empty")
	ErrStoreFull     = errors.New("replay: store is at capacity with active pending calls")
	ErrCallNotFound  = errors.New("replay: call_id not found in store")
	ErrInvalidConfig = errors.New("replay: invalid store configuration")
	ErrCallReleased  = errors.New("replay: in-flight call was released without caching")
)

// CallStatus models the explicit lifecycle state of a tracked replay key.
type CallStatus string

const (
	StatusPending CallStatus = "pending"
	StatusReady   CallStatus = "ready"
	StatusFailed  CallStatus = "failed"
)

// Valid reports whether s is a recognized CallStatus.
func (s CallStatus) Valid() bool {
	switch s {
	case StatusPending, StatusReady, StatusFailed:
		return true
	default:
		return false
	}
}

// StoredResponse holds a settled upstream HTTP response cached for idempotent
// replay after actor suspension and wake.
type StoredResponse struct {
	StatusCode  int         `json:"status_code"`
	ContentType string      `json:"content_type,omitempty"`
	Headers     http.Header `json:"headers,omitempty"`
	Body        []byte      `json:"body,omitempty"`
	ErrorMsg    string      `json:"error_msg,omitempty"`
	CompletedAt time.Time   `json:"completed_at"`
}

// ClaimResult describes the outcome of ClaimOrWait.
// When Owned is true, the caller won the single-flight slot for the key and
// must settle the entry via Complete, Fail, or Release. When Owned is false,
// Status is Ready or Failed and Response holds a deep copy of the settled
// result.
type ClaimResult struct {
	Owned    bool
	Status   CallStatus
	Response StoredResponse
}

// Config configures a bounded replay Store.
type Config struct {
	MaxEntries int
	MaxBytes   int64
	TTL        time.Duration
	Now        func() time.Time
}

// ScopeKey builds an isolation-safe replay cache key scoped to session,
// atespace, X-Agent-Call-Id, and the SHA-256 digest of the raw request body.
// This prevents cross-session/cross-tenant cache reads and rejects stale hits
// when a caller reuses a call ID with a modified payload.
func ScopeKey(sessionID, atespace, callID string, rawBody []byte) string {
	sum := sha256.Sum256(rawBody)
	return strings.TrimSpace(sessionID) + "\x00" +
		strings.TrimSpace(atespace) + "\x00" +
		strings.TrimSpace(callID) + "\x00" +
		hex.EncodeToString(sum[:])
}

type record struct {
	key        string
	status     CallStatus
	resp       StoredResponse
	sizeBytes  int64
	released   bool
	releaseErr error
	createdAt  time.Time
	updatedAt  time.Time
	doneCh     chan struct{}
}

// Store is a concurrency-safe, entry- and byte-bounded, TTL-evicting
// single-flight replay cache.
type Store struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	ttl        time.Duration
	nowFn      func() time.Time
	entries    map[string]*record
	totalBytes int64
}

// New creates a Store from cfg. Zero MaxEntries, MaxBytes, or TTL fall back to
// package defaults; negative values return ErrInvalidConfig.
func New(cfg Config) (*Store, error) {
	if cfg.MaxEntries < 0 || cfg.MaxBytes < 0 || cfg.TTL < 0 {
		return nil, fmt.Errorf("%w: max_entries, max_bytes, and ttl must be non-negative", ErrInvalidConfig)
	}
	maxEntries := cfg.MaxEntries
	if maxEntries == 0 {
		maxEntries = DefaultMaxEntries
	}
	maxBytes := cfg.MaxBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxBytes
	}
	ttl := cfg.TTL
	if ttl == 0 {
		ttl = DefaultTTL
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Store{
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		ttl:        ttl,
		nowFn:      nowFn,
		entries:    make(map[string]*record),
	}, nil
}

// ClaimOrWait atomically claims key for single-flight execution or waits for an
// existing in-flight/settled entry to finish.
//
//   - If key is absent (or expired), inserts a pending record and returns
//     ClaimResult{Owned: true, Status: StatusPending}. The caller must settle
//     it via Complete, Fail, or Release.
//   - If key is already settled (ready or failed), returns immediately with
//     Owned=false and a deep copy of StoredResponse.
//   - If key is currently pending, blocks on doneCh until settlement, Release,
//     or ctx cancellation.
func (s *Store) ClaimOrWait(ctx context.Context, key string) (ClaimResult, error) {
	id := strings.TrimSpace(key)
	if id == "" {
		return ClaimResult{}, ErrEmptyCallID
	}

	s.mu.Lock()
	now := s.nowFn()
	s.evictExpiredLocked(now)

	if rec, ok := s.entries[id]; ok {
		if rec.status != StatusPending {
			res := ClaimResult{
				Owned:    false,
				Status:   rec.status,
				Response: cloneResponse(rec.resp),
			}
			s.mu.Unlock()
			return res, nil
		}
		doneCh := rec.doneCh
		s.mu.Unlock()

		select {
		case <-doneCh:
		case <-ctx.Done():
			return ClaimResult{Owned: false, Status: StatusPending}, ctx.Err()
		}

		// rec is immutable once doneCh closes; read under lock to synchronize
		// memory visibility even if the key was later evicted or released.
		s.mu.Lock()
		released := rec.released
		relErr := rec.releaseErr
		res := ClaimResult{
			Owned:    false,
			Status:   rec.status,
			Response: cloneResponse(rec.resp),
		}
		s.mu.Unlock()
		if released {
			if relErr == nil {
				relErr = ErrCallReleased
			}
			return ClaimResult{Owned: false, Status: StatusFailed, Response: res.Response}, relErr
		}
		return res, nil
	}

	if len(s.entries) >= s.maxEntries {
		if !s.evictOldestSettledLocked() {
			s.mu.Unlock()
			return ClaimResult{}, ErrStoreFull
		}
	}

	s.entries[id] = &record{
		key:       id,
		status:    StatusPending,
		createdAt: now,
		updatedAt: now,
		doneCh:    make(chan struct{}),
	}
	s.mu.Unlock()
	return ClaimResult{Owned: true, Status: StatusPending}, nil
}

// Complete transitions a pending key to StatusReady, deep-copies resp, enforces
// MaxBytes by evicting oldest settled entries if needed, and closes doneCh to
// unblock all waiting callers. Repeated calls on an already settled entry are
// idempotent no-ops.
func (s *Store) Complete(key string, resp StoredResponse) error {
	id := strings.TrimSpace(key)
	if id == "" {
		return ErrEmptyCallID
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.entries[id]
	if !ok {
		return ErrCallNotFound
	}
	if rec.status != StatusPending {
		return nil
	}

	now := s.nowFn()
	cp := cloneResponse(resp)
	if cp.StatusCode == 0 {
		cp.StatusCode = http.StatusOK
	}
	if cp.CompletedAt.IsZero() {
		cp.CompletedAt = now
	}
	entrySize := estimateResponseBytes(cp)

	rec.status = StatusReady
	rec.resp = cp
	rec.sizeBytes = entrySize
	rec.updatedAt = now

	// Enforce MaxBytes cap strictly. Waiters already holding rec still receive
	// the completed snapshot via doneCh even if an oversized response cannot be
	// retained in the cache map.
	if entrySize > s.maxBytes {
		delete(s.entries, id)
	} else {
		for s.totalBytes+entrySize > s.maxBytes {
			if !s.evictOldestSettledExcludingLocked(id) {
				break
			}
		}
		if s.totalBytes+entrySize > s.maxBytes {
			delete(s.entries, id)
		} else {
			s.totalBytes += entrySize
		}
	}

	close(rec.doneCh)
	return nil
}

// Fail transitions a pending key to StatusFailed with statusCode (defaulting
// to 502 Bad Gateway when <= 0) and wakes all waiting callers. Repeated calls
// on an already settled entry are idempotent no-ops.
func (s *Store) Fail(key string, statusCode int, errMsg string) error {
	id := strings.TrimSpace(key)
	if id == "" {
		return ErrEmptyCallID
	}
	if statusCode <= 0 {
		statusCode = http.StatusBadGateway
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.entries[id]
	if !ok {
		return ErrCallNotFound
	}
	if rec.status != StatusPending {
		return nil
	}

	now := s.nowFn()
	cp := StoredResponse{
		StatusCode:  statusCode,
		ErrorMsg:    errMsg,
		CompletedAt: now,
	}
	entrySize := estimateResponseBytes(cp)
	rec.status = StatusFailed
	rec.resp = cp
	rec.sizeBytes = entrySize
	rec.updatedAt = now
	if entrySize <= s.maxBytes {
		for s.totalBytes+entrySize > s.maxBytes {
			if !s.evictOldestSettledExcludingLocked(id) {
				break
			}
		}
		if s.totalBytes+entrySize <= s.maxBytes {
			s.totalBytes += entrySize
		} else {
			delete(s.entries, id)
		}
	} else {
		delete(s.entries, id)
	}
	close(rec.doneCh)
	return nil
}

// Release aborts a pending single-flight claim WITHOUT negative-caching it in
// the store. Any concurrent callers blocked in ClaimOrWait wake immediately
// with releaseErr (defaulting to ErrCallReleased) and optional statusCode/msg,
// while future retries can immediately claim the key cleanly.
func (s *Store) Release(key string, statusCode int, errMsg string, releaseErr error) {
	id := strings.TrimSpace(key)
	if id == "" {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.entries[id]
	if !ok || rec.status != StatusPending {
		return
	}
	delete(s.entries, id)

	if releaseErr == nil {
		releaseErr = ErrCallReleased
	}
	rec.status = StatusFailed
	rec.released = true
	rec.releaseErr = releaseErr
	rec.resp = StoredResponse{
		StatusCode:  statusCode,
		ErrorMsg:    errMsg,
		CompletedAt: s.nowFn(),
	}
	rec.updatedAt = rec.resp.CompletedAt
	close(rec.doneCh)
}

// Lookup inspects the current non-expired state of key without blocking or
// inserting a record.
func (s *Store) Lookup(key string) (CallStatus, StoredResponse, bool) {
	id := strings.TrimSpace(key)
	if id == "" {
		return "", StoredResponse{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	s.evictExpiredLocked(now)
	rec, ok := s.entries[id]
	if !ok {
		return "", StoredResponse{}, false
	}
	return rec.status, cloneResponse(rec.resp), true
}

// Size returns the current number of entries tracked in the store.
func (s *Store) Size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

// TotalBytes returns the current total cached payload bytes retained in the store.
func (s *Store) TotalBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalBytes
}

// EvictExpired removes all settled entries whose age is >= TTL. Pending entries
// are never evicted while in flight.
func (s *Store) EvictExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.evictExpiredLocked(s.nowFn())
}

func (s *Store) evictExpiredLocked(now time.Time) int {
	evicted := 0
	for id, rec := range s.entries {
		if rec.status == StatusPending {
			continue
		}
		if now.Sub(rec.updatedAt) >= s.ttl {
			s.deleteEntryLocked(id, rec)
			evicted++
		}
	}
	return evicted
}

func (s *Store) evictOldestSettledLocked() bool {
	return s.evictOldestSettledExcludingLocked("")
}

func (s *Store) evictOldestSettledExcludingLocked(excludeID string) bool {
	var oldestID string
	var oldestRec *record
	var oldestTime time.Time
	for id, rec := range s.entries {
		if id == excludeID || rec.status == StatusPending {
			continue
		}
		if oldestRec == nil || rec.updatedAt.Before(oldestTime) {
			oldestID = id
			oldestRec = rec
			oldestTime = rec.updatedAt
		}
	}
	if oldestRec == nil {
		return false
	}
	s.deleteEntryLocked(oldestID, oldestRec)
	return true
}

func (s *Store) deleteEntryLocked(id string, rec *record) {
	delete(s.entries, id)
	s.totalBytes -= rec.sizeBytes
	if s.totalBytes < 0 {
		s.totalBytes = 0
	}
}

func estimateResponseBytes(r StoredResponse) int64 {
	n := int64(len(r.Body) + len(r.ContentType) + len(r.ErrorMsg))
	for k, vals := range r.Headers {
		n += int64(len(k))
		for _, v := range vals {
			n += int64(len(v))
		}
	}
	if n < 0 {
		return 0
	}
	return n
}

func cloneResponse(src StoredResponse) StoredResponse {
	var bodyCopy []byte
	if src.Body != nil {
		bodyCopy = make([]byte, len(src.Body))
		copy(bodyCopy, src.Body)
	}
	return StoredResponse{
		StatusCode:  src.StatusCode,
		ContentType: src.ContentType,
		Headers:     src.Headers.Clone(),
		Body:        bodyCopy,
		ErrorMsg:    src.ErrorMsg,
		CompletedAt: src.CompletedAt,
	}
}
