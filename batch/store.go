// Package batch implements durable idempotency for observation batches.
//
// A batch agent supplies a caller-chosen token together with a list of
// observations. The first submission for a token is processed and its full
// outcome is recorded. Every later submission carrying the same token and the
// same payload receives the recorded outcome instead of being processed again.
// Records are part of the restartable checkpoint, so deduplication survives a
// process restart.
package batch

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Record is the persisted outcome of one batch token. Body is the exact JSON
// response returned to the first submission (as produced by the HTTP layer).
type Record struct {
	Token       string          `json:"token"`
	Fingerprint string          `json:"fingerprint"`
	Status      int             `json:"status"`
	Body        json.RawMessage `json:"body"`
	CreatedAt   time.Time       `json:"created_at"`
}

// State is the checkpoint payload for the token store.
type State struct {
	Records []Record `json:"records"`
}

// Store is a concurrency-safe token deduplication table.
type Store struct {
	mu      sync.RWMutex
	records map[string]Record
	order   []string
}

// NewStore creates an empty token store.
func NewStore() *Store {
	return &Store{records: map[string]Record{}}
}

// Get returns the record recorded for token.
func (s *Store) Get(token string) (Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.records[token]
	return r, ok
}

// Put records r under its token. If the token already exists the existing
// record is kept and returned together with existed=true; the new record is
// discarded.
func (s *Store) Put(r Record) (Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.records[r.Token]; ok {
		return existing, true
	}
	s.records[r.Token] = r
	s.order = append(s.order, r.Token)
	return r, false
}

// Delete removes a token record. It is used when a checkpoint save fails so a
// client retry can reprocess the batch instead of replaying an outcome that
// never reached durable storage.
func (s *Store) Delete(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.records[token]; !ok {
		return
	}
	delete(s.records, token)
	for i, t := range s.order {
		if t == token {
			s.order = append(s.order[:i], s.order[i+1:]...)
			break
		}
	}
}

// Len returns the number of recorded tokens.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.order)
}

// Export returns a copy of the persisted state in submission order.
func (s *Store) Export() State {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := State{Records: make([]Record, 0, len(s.order))}
	for _, t := range s.order {
		st.Records = append(st.Records, s.records[t])
	}
	return st
}

// Restore replaces the store contents from checkpoint state.
func (s *Store) Restore(st State) error {
	next := NewStore()
	seen := map[string]bool{}
	for i, r := range st.Records {
		if r.Token == "" {
			return fmt.Errorf("invalid batch record at index %d: empty token", i)
		}
		if seen[r.Token] {
			return fmt.Errorf("duplicate batch token %q in checkpoint", r.Token)
		}
		seen[r.Token] = true
		if r.Status == 0 {
			r.Status = 200
		}
		if len(r.Body) == 0 {
			return fmt.Errorf("invalid batch record %q: empty response body", r.Token)
		}
		if !json.Valid(r.Body) {
			return fmt.Errorf("invalid batch record %q: response body is not JSON", r.Token)
		}
		next.records[r.Token] = r
		next.order = append(next.order, r.Token)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = next.records
	s.order = next.order
	return nil
}

// Fingerprint returns a stable hex digest of the batch payload. Tokens with the
// same value but different payloads are treated as a reused idempotency key.
func Fingerprint(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		// All supported payloads are JSON-serializable; a failure here is a
		// programming error rather than a request error.
		panic(fmt.Sprintf("batch: cannot fingerprint payload: %v", err))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// ErrTokenConflict is returned when a token is reused with a different payload.
var ErrTokenConflict = errors.New("batch token already used with a different request payload")
