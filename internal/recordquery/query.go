// Package recordquery provides deterministic filtering, sorting, and cursor
// pagination for prepared recording summaries. It has no storage or filesystem
// responsibilities.
package recordquery

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/preview"
	"github.com/integrated-recorder/core/internal/sourceinfo"
)

const (
	defaultLimit = 50
	maximumLimit = 100
	maxCursorLen = 4096
	maxSearchLen = 128
	maxFilterLen = 128
	defaultSort  = "-started_at"
)

var errInvalidQuery = errors.New("invalid recording query")

// Item is a prepared recording read-model item. Fields are populated by the
// caller from canonical recording data and management projections.
type Item struct {
	UnitKind              domain.UnitKind    `json:"unit_kind,omitempty"`
	WatchID               string             `json:"watch_id,omitempty"`
	Source                *sourceinfo.Source `json:"source,omitempty"`
	ID                    string             `json:"id"`
	Title                 string             `json:"title"`
	AdapterID             string             `json:"adapter_id"`
	AdapterName           string             `json:"adapter_name"`
	State                 string             `json:"state"`
	ResourceType          string             `json:"resource_type,omitempty"`
	ResourceID            string             `json:"resource_id,omitempty"`
	Tags                  []string           `json:"tags"`
	StartedAt             time.Time          `json:"started_at"`
	CreatedAt             time.Time          `json:"created_at"`
	DurationSeconds       float64            `json:"duration_seconds"`
	ArchiveSizeBytes      *int64             `json:"archive_size_bytes"`
	MediaPayloadSizeBytes int64              `json:"media_payload_size_bytes"`
	ManifestSizeBytes     int64              `json:"manifest_size_bytes"`
	InitPayloadSizeBytes  int64              `json:"init_payload_size_bytes"`
	SegmentCount          int                `json:"segment_count"`
	InitSegmentCount      int                `json:"init_segment_count"`
	ManifestSnapshotCount int                `json:"manifest_snapshot_count"`
	GapCount              int                `json:"gap_count"`
	GapSegmentCount       int                `json:"gap_segment_count"`
	GapDurationSeconds    *float64           `json:"gap_duration_seconds"`
	Integrity             string             `json:"integrity"`
	Preview               *preview.Summary   `json:"preview,omitempty"`
	StatisticsStatus      string             `json:"statistics_status"`
	UnavailableFields     []string           `json:"unavailable_fields"`
}

// Query contains the normalized recording-list filters. StartedAfter and
// StartedBefore are inclusive UTC boundaries. A zero Limit means defaultLimit;
// limits above maximumLimit are clamped, while negative limits are rejected.
type Query struct {
	Channel       string
	Broadcast     string
	Q             string
	State         string
	Adapter       string
	ResourceType  string
	StartedAfter  *time.Time
	StartedBefore *time.Time
	HasGaps       *bool
	Integrity     string
	Tag           string
	Sort          string
	Limit         int
	Cursor        string
}

// Result is one page of recording summaries. Total counts matching items
// before pagination.
type Result struct {
	Items      []Item `json:"items"`
	NextCursor string `json:"next_cursor"`
	Total      int    `json:"total"`
}

var validSorts = map[string]string{
	"started_at":  "started_at",
	"-started_at": "started_at",
	"created_at":  "created_at",
	"-created_at": "created_at",
	"duration":    "duration",
	"-duration":   "duration",
	"size":        "size",
	"-size":       "size",
}

// ParseQuery parses and validates the supported URL query parameters. Limits
// greater than 100 are clamped; a negative limit is rejected.
func ParseQuery(values url.Values) (Query, error) {
	allowed := map[string]struct{}{
		"q": {}, "channel": {}, "broadcast": {}, "state": {}, "adapter": {}, "resource_type": {},
		"started_after": {}, "started_before": {}, "has_gaps": {},
		"integrity": {}, "tag": {}, "sort": {}, "limit": {}, "cursor": {},
	}
	for key, entries := range values {
		if _, ok := allowed[key]; !ok || len(entries) > 1 {
			return Query{}, fmt.Errorf("%w: unsupported or repeated query parameter", errInvalidQuery)
		}
	}
	var q Query
	var err error
	if q.Q, err = one(values, "q"); err != nil {
		return Query{}, err
	}
	if q.Channel, err = one(values, "channel"); err != nil {
		return Query{}, err
	}
	if q.Broadcast, err = one(values, "broadcast"); err != nil {
		return Query{}, err
	}
	if q.State, err = one(values, "state"); err != nil {
		return Query{}, err
	}
	if q.Adapter, err = one(values, "adapter"); err != nil {
		return Query{}, err
	}
	if q.ResourceType, err = one(values, "resource_type"); err != nil {
		return Query{}, err
	}
	if q.Integrity, err = one(values, "integrity"); err != nil {
		return Query{}, err
	}
	if q.Tag, err = one(values, "tag"); err != nil {
		return Query{}, err
	}
	if q.Sort, err = one(values, "sort"); err != nil {
		return Query{}, err
	}
	if q.Cursor, err = one(values, "cursor"); err != nil {
		return Query{}, err
	}
	if q.Limit, err = parseLimit(values); err != nil {
		return Query{}, err
	}
	if q.StartedAfter, err = parseDate(values, "started_after"); err != nil {
		return Query{}, err
	}
	if q.StartedBefore, err = parseDate(values, "started_before"); err != nil {
		return Query{}, err
	}
	if raw, e := one(values, "has_gaps"); e != nil {
		return Query{}, e
	} else if raw != "" {
		v, e := strconv.ParseBool(raw)
		if e != nil {
			return Query{}, fmt.Errorf("%w: has_gaps must be true or false", errInvalidQuery)
		}
		q.HasGaps = &v
	}
	return normalize(q)
}

func one(values url.Values, key string) (string, error) {
	vs, ok := values[key]
	if !ok || len(vs) == 0 {
		return "", nil
	}
	if len(vs) != 1 {
		return "", fmt.Errorf("%w: %s must occur once", errInvalidQuery, key)
	}
	return strings.TrimSpace(vs[0]), nil
}

func parseLimit(values url.Values) (int, error) {
	raw, err := one(values, "limit")
	if err != nil {
		return 0, err
	}
	if raw == "" {
		return defaultLimit, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 0 {
		return 0, fmt.Errorf("%w: limit must be a non-negative integer", errInvalidQuery)
	}
	if limit == 0 {
		return defaultLimit, nil
	}
	if limit > maximumLimit {
		return maximumLimit, nil
	}
	return limit, nil
}

func parseDate(values url.Values, key string) (*time.Time, error) {
	raw, err := one(values, key)
	if err != nil || raw == "" {
		return nil, err
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %s must be RFC3339", errInvalidQuery, key)
	}
	t = t.UTC()
	return &t, nil
}

func normalize(q Query) (Query, error) {
	q.Q = strings.TrimSpace(q.Q)
	q.State = strings.TrimSpace(q.State)
	q.Adapter = strings.TrimSpace(q.Adapter)
	q.ResourceType = strings.TrimSpace(q.ResourceType)
	q.Integrity = strings.TrimSpace(q.Integrity)
	q.Tag = strings.TrimSpace(q.Tag)
	q.Cursor = strings.TrimSpace(q.Cursor)
	q.Sort = strings.TrimSpace(q.Sort)
	if q.Sort == "" {
		q.Sort = defaultSort
	}
	if _, ok := validSorts[q.Sort]; !ok {
		return Query{}, fmt.Errorf("%w: unsupported sort", errInvalidQuery)
	}
	if q.Limit < 0 {
		return Query{}, fmt.Errorf("%w: limit must be non-negative", errInvalidQuery)
	}
	if q.Limit == 0 {
		q.Limit = defaultLimit
	}
	if q.Limit > maximumLimit {
		q.Limit = maximumLimit
	}
	if (q.Channel != "" && !sourceinfo.ValidKey(q.Channel)) || (q.Broadcast != "" && !sourceinfo.ValidKey(q.Broadcast)) {
		return Query{}, errInvalidQuery
	}
	if len(q.Q) > maxSearchLen || !validFilter(q.Q) ||
		len(q.State) > maxFilterLen || !validFilter(q.State) ||
		len(q.Adapter) > maxFilterLen || !validFilter(q.Adapter) ||
		len(q.ResourceType) > maxFilterLen || !validFilter(q.ResourceType) ||
		len(q.Integrity) > maxFilterLen || !validFilter(q.Integrity) ||
		len(q.Tag) > maxFilterLen || !validFilter(q.Tag) {
		return Query{}, fmt.Errorf("%w: filter is invalid or too long", errInvalidQuery)
	}
	if q.StartedAfter != nil && q.StartedBefore != nil && q.StartedAfter.After(*q.StartedBefore) {
		return Query{}, fmt.Errorf("%w: started_after must not be after started_before", errInvalidQuery)
	}
	if len(q.Cursor) > maxCursorLen {
		return Query{}, fmt.Errorf("%w: cursor is too long", errInvalidQuery)
	}
	return q, nil
}

func validFilter(value string) bool {
	if !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// Page applies filters before sorting and pagination. The input slice is never
// modified. Cursor fingerprints intentionally exclude limit so clients may
// change page size while continuing the same filtered query.
func Page(items []Item, query Query) (Result, error) {
	s, err := newSelection(query, false, len(items))
	if err != nil {
		return Result{}, err
	}
	for i := range items {
		if _, _, err := s.Offer(&items[i]); err != nil {
			return Result{}, err
		}
	}
	return s.Finish()
}

// Selection collects one stable page while a manager streams recording headers.
// Only the page and its lookahead candidate are held. Unordered sources also
// need a duplicate-ID set. Ordered sources check a strict high-water mark.
type Selection struct {
	query       Query
	fingerprint string
	order       sortOrder
	needle      string
	anchor      *Item
	anchorErr   error
	seen        map[string]struct{}
	lastID      string
	total       int
	slots       []Item
	rows        []*Item
	oldest      int
	monotone    bool
	previous    *Item
}

// NewSelection requires strictly ascending, unique IDs when increasingIDs is
// true. The public result still uses the caller's requested ordering.
// Validate cursor values before a streaming caller starts reading storage.
// Page retains its original input-item error precedence for in-memory callers.
func NewSelection(query Query, increasingIDs bool) (*Selection, error) {
	s, err := newSelection(query, increasingIDs, 0)
	if err != nil {
		return nil, err
	}
	if s.anchorErr != nil {
		return nil, s.anchorErr
	}
	return s, nil
}

func newSelection(query Query, increasingIDs bool, count int) (*Selection, error) {
	q, err := normalize(query)
	if err != nil {
		return nil, err
	}
	fingerprint, err := filterFingerprint(q)
	if err != nil {
		return nil, err
	}
	var cursor *cursorData
	if q.Cursor != "" {
		cursor, err = decodeCursor(q.Cursor)
		if err != nil {
			return nil, err
		}
		if cursor.Version != 1 || cursor.Fingerprint != fingerprint || cursor.Key != validSorts[q.Sort] {
			return nil, fmt.Errorf("%w: cursor does not match query", errInvalidQuery)
		}
	}
	var anchor Item
	var anchorErr error
	if cursor != nil {
		anchor, anchorErr = cursorItem(*cursor, q.Sort)
	}

	s := &Selection{query: q, fingerprint: fingerprint, order: parseSortOrder(q.Sort),
		needle: strings.ToLower(q.Q), anchorErr: anchorErr, monotone: true,
		slots: make([]Item, q.Limit+1), rows: make([]*Item, 0, q.Limit+1)}
	if cursor != nil {
		s.anchor = &anchor
	}
	if !increasingIDs {
		s.seen = make(map[string]struct{}, count)
	}
	return s, nil
}

// ReserveIDs sizes the duplicate check when the unordered input count becomes
// known after cursor validation. It must never discard IDs already offered.
func (s *Selection) ReserveIDs(count int) {
	if s.seen != nil && len(s.seen) == 0 && count > 0 {
		s.seen = make(map[string]struct{}, count)
	}
}

// Offer copies a retained summary. The caller can keep additional per-row
// data for the same bounded set by dropping evictedID before adding item.ID.
func (s *Selection) Offer(item *Item) (kept bool, evictedID string, err error) {
	if item == nil || item.ID == "" {
		return false, "", fmt.Errorf("%w: item ID is required", errInvalidQuery)
	}
	if s.seen != nil {
		if _, ok := s.seen[item.ID]; ok {
			return false, "", fmt.Errorf("%w: duplicate item ID", errInvalidQuery)
		}
		s.seen[item.ID] = struct{}{}
	} else {
		if item.ID <= s.lastID {
			return false, "", fmt.Errorf("%w: unordered item ID", errInvalidQuery)
		}
		s.lastID = item.ID
	}
	if err := validateItem(item); err != nil {
		return false, "", err
	}
	if !matches(item, &s.query, s.needle) {
		return false, "", nil
	}
	s.total++
	if s.anchor != nil && (s.anchorErr != nil || compareOrdered(item, s.anchor, s.order) <= 0) {
		return false, "", nil
	}

	// An improving prefix needs only a circular suffix. On the first change
	// of direction, promote that suffix to a max heap. Previously discarded
	// rows already have at least limit+1 better candidates.
	if s.monotone && s.previous != nil && compareOrdered(item, s.previous, s.order) >= 0 {
		sort.Slice(s.rows, func(i, j int) bool { return compareOrdered(s.rows[i], s.rows[j], s.order) > 0 })
		s.monotone = false
	}
	if len(s.rows) < len(s.slots) {
		slot := &s.slots[len(s.rows)]
		*slot = *item
		if s.monotone {
			s.rows = append(s.rows, slot)
			s.previous = slot
		} else {
			pushTopK(&s.rows, slot, s.order)
		}
		return true, "", nil
	}
	if s.monotone {
		slot := s.rows[s.oldest]
		evictedID = slot.ID
		*slot = *item
		s.previous = slot
		s.oldest = (s.oldest + 1) % len(s.rows)
		return true, evictedID, nil
	}
	if compareOrdered(item, s.rows[0], s.order) >= 0 {
		return false, "", nil
	}
	evictedID = s.rows[0].ID
	*s.rows[0] = *item
	siftDown(s.rows, s.order)
	return true, evictedID, nil
}

// Finish returns the page after the last input row.
func (s *Selection) Finish() (Result, error) {
	if s.anchorErr != nil {
		return Result{}, s.anchorErr
	}
	filtered, q, order := s.rows, s.query, s.order
	sort.Slice(filtered, func(i, j int) bool { return compareOrdered(filtered[i], filtered[j], order) < 0 })
	end := min(q.Limit, len(filtered))
	pageItems := make([]Item, end)
	for i, item := range filtered[:end] {
		pageItems[i] = *item
	}
	next := ""
	if len(filtered) > q.Limit && end > 0 {
		last := pageItems[len(pageItems)-1]
		var err error
		next, err = encodeCursor(last, q.Sort, s.fingerprint)
		if err != nil {
			return Result{}, err
		}
	}
	return Result{Items: pageItems, NextCursor: next, Total: s.total}, nil
}

type sortOrder struct {
	key  string
	desc bool
}

func parseSortOrder(sortKey string) sortOrder {
	return sortOrder{key: strings.TrimPrefix(sortKey, "-"), desc: strings.HasPrefix(sortKey, "-")}
}

// The root is the least preferred row still eligible for this page.
func pushTopK(items *[]*Item, item *Item, order sortOrder) {
	heap := append(*items, item)
	index := len(heap) - 1
	for index > 0 {
		parent := (index - 1) / 2
		if compareOrdered(heap[parent], heap[index], order) >= 0 {
			break
		}
		heap[parent], heap[index] = heap[index], heap[parent]
		index = parent
	}
	*items = heap
}

func siftDown(heap []*Item, order sortOrder) {
	for index := 0; ; {
		left := index*2 + 1
		if left >= len(heap) {
			break
		}
		worst := left
		right := left + 1
		if right < len(heap) && compareOrdered(heap[left], heap[right], order) < 0 {
			worst = right
		}
		if compareOrdered(heap[index], heap[worst], order) >= 0 {
			break
		}
		heap[index], heap[worst] = heap[worst], heap[index]
		index = worst
	}
}

func validateItem(item *Item) error {
	if math.IsNaN(item.DurationSeconds) || math.IsInf(item.DurationSeconds, 0) || item.DurationSeconds < 0 {
		return fmt.Errorf("%w: invalid duration summary", errInvalidQuery)
	}
	if item.ArchiveSizeBytes != nil && *item.ArchiveSizeBytes < 0 || item.MediaPayloadSizeBytes < 0 || item.ManifestSizeBytes < 0 || item.InitPayloadSizeBytes < 0 || item.SegmentCount < 0 || item.InitSegmentCount < 0 || item.ManifestSnapshotCount < 0 || item.GapCount < 0 || item.GapSegmentCount < 0 {
		return fmt.Errorf("%w: invalid statistics summary", errInvalidQuery)
	}
	if item.GapDurationSeconds != nil && (math.IsNaN(*item.GapDurationSeconds) || math.IsInf(*item.GapDurationSeconds, 0) || *item.GapDurationSeconds < 0) {
		return fmt.Errorf("%w: invalid gap duration summary", errInvalidQuery)
	}
	return nil
}

func matches(item *Item, q *Query, searchNeedle string) bool {
	if q.Channel != "" && (item.Source == nil || item.Source.ChannelKey != q.Channel) {
		return false
	}
	if q.Broadcast != "" && (item.Source == nil || item.Source.BroadcastKey != q.Broadcast) {
		return false
	}
	if q.Q != "" {
		found := containsFold(item.Title, searchNeedle) || containsFold(item.AdapterID, searchNeedle) || containsFold(item.AdapterName, searchNeedle) || containsFold(item.ResourceID, searchNeedle)
		if !found && item.Source != nil {
			found = containsFold(item.Source.ChannelID, searchNeedle) || containsFold(item.Source.ChannelName, searchNeedle) || containsFold(item.Source.Title, searchNeedle) || containsFold(item.Source.Category, searchNeedle)
		}
		if !found {
			for _, tag := range item.Tags {
				if containsFold(tag, searchNeedle) {
					found = true
					break
				}
			}
		}
		if !found {
			return false
		}
	}
	if q.State != "" && item.State != q.State {
		return false
	}
	if q.Adapter != "" && item.AdapterID != q.Adapter {
		return false
	}
	if q.ResourceType != "" && item.ResourceType != q.ResourceType {
		return false
	}
	if q.StartedAfter != nil && item.StartedAt.Before(*q.StartedAfter) {
		return false
	}
	if q.StartedBefore != nil && item.StartedAt.After(*q.StartedBefore) {
		return false
	}
	if q.HasGaps != nil {
		hasGaps := item.GapCount > 0 || item.GapSegmentCount > 0
		if hasGaps != *q.HasGaps {
			return false
		}
	}
	if q.Integrity != "" && item.Integrity != q.Integrity {
		return false
	}
	if q.Tag != "" && !hasTag(item.Tags, q.Tag) {
		return false
	}
	return true
}

func containsFold(value, lowerNeedle string) bool {
	// Adapter names and identifiers often repeat across the entire archive.
	// Fold short ASCII fields on the stack instead of allocating per match.
	var folded [128]byte
	if len(value) <= len(folded) {
		for i := 0; i < len(value); i++ {
			c := value[i]
			if c >= 0x80 {
				return strings.Contains(strings.ToLower(value), lowerNeedle)
			}
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			folded[i] = c
		}
		return bytes.Contains(folded[:len(value)], []byte(lowerNeedle))
	}
	return strings.Contains(strings.ToLower(value), lowerNeedle)
}

func hasTag(tags []string, wanted string) bool {
	for _, tag := range tags {
		if strings.EqualFold(tag, wanted) {
			return true
		}
	}
	return false
}

func sortItems(items []Item, sortKey string) {
	order := parseSortOrder(sortKey)
	sort.Slice(items, func(i, j int) bool { return compareOrdered(&items[i], &items[j], order) < 0 })
}

func compare(a, b Item, sortKey string) int {
	return compareOrdered(&a, &b, parseSortOrder(sortKey))
}

func compareOrdered(a, b *Item, order sortOrder) int {
	primary := 0
	switch order.key {
	case "started_at":
		primary = compareTime(a.StartedAt, b.StartedAt)
	case "created_at":
		primary = compareTime(a.CreatedAt, b.CreatedAt)
	case "duration":
		primary = compareFloat(a.DurationSeconds, b.DurationSeconds)
	case "size":
		primary = compareArchiveSize(a.ArchiveSizeBytes, b.ArchiveSizeBytes, order.desc)
	}
	if order.desc && order.key != "size" {
		primary = -primary
	}
	if primary != 0 {
		return primary
	}
	return strings.Compare(a.ID, b.ID)
}

// compareArchiveSize keeps unknown sizes last in either direction. Direction
// applies only when both values are known.
func compareArchiveSize(a, b *int64, desc bool) int {
	if a == nil {
		if b == nil {
			return 0
		}
		return 1
	}
	if b == nil {
		return -1
	}
	result := compareInt64(*a, *b)
	if desc {
		return -result
	}
	return result
}

func archiveSizeValue(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func compareTime(a, b time.Time) int {
	if a.Before(b) {
		return -1
	}
	if a.After(b) {
		return 1
	}
	return 0
}

func compareFloat(a, b float64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func compareInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

type cursorData struct {
	Version     int    `json:"v"`
	Key         string `json:"k"`
	Value       string `json:"x"`
	ID          string `json:"i"`
	Fingerprint string `json:"f"`
	Missing     bool   `json:"m,omitempty"`
}

func encodeCursor(item Item, sortKey, fingerprint string) (string, error) {
	key := validSorts[sortKey]
	value, err := sortValue(item, key)
	if err != nil {
		return "", err
	}
	missing := key == "size" && item.ArchiveSizeBytes == nil
	data, err := json.Marshal(cursorData{Version: 1, Key: key, Value: value, ID: item.ID, Fingerprint: fingerprint, Missing: missing})
	if err != nil {
		return "", fmt.Errorf("encode cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func decodeCursor(raw string) (*cursorData, error) {
	if len(raw) > maxCursorLen {
		return nil, fmt.Errorf("%w: cursor is too long", errInvalidQuery)
	}
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil || len(data) > maxCursorLen {
		return nil, fmt.Errorf("%w: malformed cursor", errInvalidQuery)
	}
	var cursor cursorData
	if err := json.Unmarshal(data, &cursor); err != nil || cursor.ID == "" || cursor.Key == "" || cursor.Value == "" || cursor.Fingerprint == "" {
		return nil, fmt.Errorf("%w: malformed cursor", errInvalidQuery)
	}
	return &cursor, nil
}

func cursorItem(cursor cursorData, sortKey string) (Item, error) {
	item := Item{ID: cursor.ID}
	key := validSorts[sortKey]
	if cursor.Missing && key != "size" {
		return Item{}, fmt.Errorf("%w: malformed cursor value", errInvalidQuery)
	}
	switch key {
	case "started_at", "created_at":
		value, err := time.Parse(time.RFC3339Nano, cursor.Value)
		if err != nil {
			return Item{}, fmt.Errorf("%w: malformed cursor value", errInvalidQuery)
		}
		if key == "started_at" {
			item.StartedAt = value
		} else {
			item.CreatedAt = value
		}
	case "duration":
		value, err := strconv.ParseFloat(cursor.Value, 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			return Item{}, fmt.Errorf("%w: malformed cursor value", errInvalidQuery)
		}
		item.DurationSeconds = value
	case "size":
		if cursor.Missing {
			if cursor.Value != "0" {
				return Item{}, fmt.Errorf("%w: malformed cursor value", errInvalidQuery)
			}
			item.ArchiveSizeBytes = nil
			break
		}
		value, err := strconv.ParseInt(cursor.Value, 10, 64)
		if err != nil {
			return Item{}, fmt.Errorf("%w: malformed cursor value", errInvalidQuery)
		}
		item.ArchiveSizeBytes = &value
	default:
		return Item{}, fmt.Errorf("%w: malformed cursor key", errInvalidQuery)
	}
	return item, nil
}

func sortValue(item Item, key string) (string, error) {
	switch key {
	case "started_at":
		return item.StartedAt.UTC().Format(time.RFC3339Nano), nil
	case "created_at":
		return item.CreatedAt.UTC().Format(time.RFC3339Nano), nil
	case "duration":
		return strconv.FormatFloat(item.DurationSeconds, 'g', -1, 64), nil
	case "size":
		return strconv.FormatInt(archiveSizeValue(item.ArchiveSizeBytes), 10), nil
	default:
		return "", fmt.Errorf("%w: unsupported cursor key", errInvalidQuery)
	}
}

func filterFingerprint(q Query) (string, error) {
	type filter struct {
		Channel       string `json:"channel,omitempty"`
		Broadcast     string `json:"broadcast,omitempty"`
		Q             string `json:"q"`
		State         string `json:"state"`
		Adapter       string `json:"adapter"`
		ResourceType  string `json:"resource_type"`
		StartedAfter  string `json:"started_after"`
		StartedBefore string `json:"started_before"`
		HasGaps       *bool  `json:"has_gaps"`
		Integrity     string `json:"integrity"`
		Tag           string `json:"tag"`
		Sort          string `json:"sort"`
	}
	f := filter{Channel: q.Channel, Broadcast: q.Broadcast, Q: q.Q, State: q.State, Adapter: q.Adapter, ResourceType: q.ResourceType, HasGaps: q.HasGaps, Integrity: q.Integrity, Tag: q.Tag, Sort: q.Sort}
	if q.StartedAfter != nil {
		f.StartedAfter = q.StartedAfter.UTC().Format(time.RFC3339Nano)
	}
	if q.StartedBefore != nil {
		f.StartedBefore = q.StartedBefore.UTC().Format(time.RFC3339Nano)
	}
	data, err := json.Marshal(f)
	if err != nil {
		return "", fmt.Errorf("fingerprint filters: %w", err)
	}
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:]), nil
}
