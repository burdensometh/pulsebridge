package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"pulsebridge/publisher"
)

// watchCursorQueryKeys lists query parameters accepted for the watch cursor.
// "cursor" is the canonical name; the others are tolerated aliases.
var watchCursorQueryKeys = []string{"cursor", "after", "revision", "revisions", "since", "offset"}

// compactThroughFields are JSON body / query field names carrying the
// compaction lower bound as "compact through revision N" (revisions <= N are
// removed and the floor becomes N).
var compactThroughFields = []string{
	"through", "compact_through", "compacted_through", "compactThrough",
	"floor", "compaction_floor", "compact_floor", "lower_bound", "lowerbound",
}

// compactBeforeFields carry "compact revisions strictly before N".
var compactBeforeFields = []string{
	"before", "compact_before", "compacted_before", "compactBefore",
}

// watch serves the cursor-based incremental watch protocol:
//
//	GET /v1/watch?cursor=<revision>
//	GET /v1/endpoints/watch?cursor=<revision>
//	GET /v1/publications/watch?cursor=<revision>
//
// A cursor inside the retained window returns only later changes; a cursor at
// or below the compaction floor returns a recomputable full snapshot plus a
// fresh cursor. POST is accepted as well with an optional JSON body
// {"cursor": N} for clients that prefer a body.
func (h *HTTP) watch(w http.ResponseWriter, r *http.Request) {
	cursor, err := watchCursor(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	switch r.Method {
	case http.MethodGet:
		// cursor already parsed from the query string.
	case http.MethodPost:
		// A JSON body may supply the cursor; query parameters still win when
		// explicitly present.
		if r.Body != nil {
			var q struct {
				Cursor uint64 `json:"cursor"`
			}
			dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
			if err := dec.Decode(&q); err != nil && !errors.Is(err, io.EOF) {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
			if !queryHasAny(r, watchCursorQueryKeys) {
				cursor = q.Cursor
			}
		}
	default:
		method(w)
		return
	}
	write(w, http.StatusOK, h.App.Watch(cursor))
}

// compact triggers log compaction at a caller supplied lower bound:
//
//	POST /v1/compact            {"through": 6}
//	POST /v1/endpoints/compact  {"floor": 6}
//	POST /v1/publications/compact ?through=6
func (h *HTTP) compact(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		method(w)
		return
	}
	fields, err := decodeLenientObject(w, r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}

	through, isBefore, ok := pickCompactBound(r, fields)
	if !ok {
		writeErr(w, http.StatusBadRequest, errors.New("compact requires a through/floor/before revision"))
		return
	}
	if isBefore {
		// "before N" drops revisions strictly smaller than N, i.e. through N-1.
		if through > 0 {
			through--
		}
	}

	res, err := h.App.Compact(through)
	if err != nil {
		if errors.Is(err, publisher.ErrFloorRegression) || errors.Is(err, publisher.ErrCompactBeyondHead) {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		writeErr(w, status(err), err)
		return
	}
	write(w, http.StatusOK, res)
}

func watchCursor(r *http.Request) (uint64, error) {
	q := r.URL.Query()
	for _, key := range watchCursorQueryKeys {
		raw := strings.TrimSpace(q.Get(key))
		if raw == "" {
			continue
		}
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid cursor parameter %q=%q: %w", key, raw, err)
		}
		return n, nil
	}
	return 0, nil
}

func queryHasAny(r *http.Request, keys []string) bool {
	q := r.URL.Query()
	for _, key := range keys {
		if strings.TrimSpace(q.Get(key)) != "" {
			return true
		}
	}
	return false
}

// decodeLenientObject decodes a JSON request body into a generic map without
// rejecting unknown fields (the compact contract accepts several alias names).
// An empty body yields an empty map; a non-object JSON body is an error.
func decodeLenientObject(w http.ResponseWriter, r *http.Request) (map[string]json.RawMessage, error) {
	defer r.Body.Close()
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	var fields map[string]json.RawMessage
	if err := dec.Decode(&fields); err != nil {
		if errors.Is(err, io.EOF) {
			return map[string]json.RawMessage{}, nil
		}
		return nil, err
	}
	if fields == nil {
		fields = map[string]json.RawMessage{}
	}
	return fields, nil
}

// pickCompactBound resolves the compaction bound from body fields first and
// then query parameters. The boolean reports whether the chosen field uses
// "before" (strict prefix) semantics.
func pickCompactBound(r *http.Request, fields map[string]json.RawMessage) (uint64, bool, bool) {
	if v, ok := pickUint64Field(fields, compactThroughFields...); ok {
		return v, false, true
	}
	if v, ok := pickUint64Field(fields, compactBeforeFields...); ok {
		return v, true, true
	}
	q := r.URL.Query()
	for _, key := range compactThroughFields {
		if raw := strings.TrimSpace(q.Get(key)); raw != "" {
			if n, err := strconv.ParseUint(raw, 10, 64); err == nil {
				return n, false, true
			}
		}
	}
	for _, key := range compactBeforeFields {
		if raw := strings.TrimSpace(q.Get(key)); raw != "" {
			if n, err := strconv.ParseUint(raw, 10, 64); err == nil {
				return n, true, true
			}
		}
	}
	return 0, false, false
}

func pickUint64Field(fields map[string]json.RawMessage, names ...string) (uint64, bool) {
	normalized := map[string]json.RawMessage{}
	for k, v := range fields {
		normalized[strings.ToLower(strings.ReplaceAll(k, "-", "_"))] = v
	}
	for _, name := range names {
		raw, ok := normalized[strings.ToLower(name)]
		if !ok {
			continue
		}
		var n uint64
		if err := json.Unmarshal(raw, &n); err == nil {
			return n, true
		}
		// Also accept string-encoded numbers.
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			if v, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64); err == nil {
				return v, true
			}
		}
	}
	return 0, false
}
