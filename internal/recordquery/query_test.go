package recordquery

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/sourceinfo"
)

func benchmarkItems(count int) []Item {
	items := make([]Item, count)
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range items {
		items[i] = Item{
			ID: fmt.Sprintf("%08d", count-i), Title: "recording",
			AdapterID: "adapter", AdapterName: "Adapter", State: "completed",
			ResourceType: "video", ResourceID: fmt.Sprintf("resource-%d", i),
			Tags: []string{"concert"}, StartedAt: base.Add(time.Duration(count-i) * time.Second),
			CreatedAt:       base.Add(time.Duration(count-i) * time.Second),
			DurationSeconds: float64(i % 7200), ArchiveSizeBytes: ptrInt64(int64(i * 4096)),
			Integrity: "verified",
		}
		if i%97 == 0 {
			items[i].Title = "target recording"
		}
	}
	return items
}

func BenchmarkPage100k(b *testing.B) {
	for _, order := range []string{"newest", "oldest", "mixed"} {
		b.Run(order, func(b *testing.B) {
			items := benchmarkItems(100_000)
			switch order {
			case "oldest":
				for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
					items[i], items[j] = items[j], items[i]
				}
			case "mixed":
				rand.New(rand.NewSource(97)).Shuffle(len(items), func(i, j int) { items[i], items[j] = items[j], items[i] })
			}
			first, err := Page(items, Query{Limit: maximumLimit})
			if err != nil || first.NextCursor == "" {
				b.Fatalf("first page cursor unavailable: %v", err)
			}
			for _, test := range []struct {
				name string
				q    Query
			}{
				{"first_page", Query{Limit: maximumLimit}},
				{"later_page", Query{Limit: maximumLimit, Cursor: first.NextCursor}},
				{"search", Query{Limit: maximumLimit, Q: "target"}},
			} {
				b.Run(test.name, func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						if _, err := Page(items, test.q); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

func fixtureItems() []Item {
	base := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)
	return []Item{
		{ID: "z", Title: "Evening", AdapterID: "owncast", AdapterName: "Owncast", State: "completed", ResourceType: "alpha", ResourceID: "res-z", Tags: []string{"concert"}, StartedAt: base.Add(24 * time.Hour), CreatedAt: base, DurationSeconds: 10, ArchiveSizeBytes: ptrInt64(100), GapDurationSeconds: ptr(0.5), GapCount: 1, Integrity: "verified"},
		{ID: "b", Title: "Morning", AdapterID: "other", AdapterName: "Other Adapter", State: "stopped", ResourceType: "beta", ResourceID: "stable-b", Tags: []string{"important"}, StartedAt: base.Add(24 * time.Hour), CreatedAt: base.Add(48 * time.Hour), DurationSeconds: 30, ArchiveSizeBytes: ptrInt64(200), GapSegmentCount: 2, Integrity: "degraded"},
		{ID: "a", Title: "Concert Live", AdapterID: "other", AdapterName: "Other Adapter", State: "completed", ResourceType: "alpha", ResourceID: "stable-a", Tags: []string{"archive"}, StartedAt: base, CreatedAt: base.Add(24 * time.Hour), DurationSeconds: 20, ArchiveSizeBytes: ptrInt64(300), GapDurationSeconds: nil, Integrity: "unknown"},
		{ID: "c", Title: "Late Show", AdapterID: "third", AdapterName: "Third", State: "interrupted", ResourceType: "gamma", ResourceID: "stable-c", Tags: []string{"concert", "important"}, StartedAt: base.Add(48 * time.Hour), CreatedAt: base.Add(72 * time.Hour), DurationSeconds: 40, ArchiveSizeBytes: ptrInt64(50), GapCount: 1, Integrity: "failed"},
	}
}

func ptr(v float64) *float64 { return &v }

func ptrInt64(v int64) *int64 { return &v }

func TestParseQueryDatesAndLimits(t *testing.T) {
	values := url.Values{
		"started_after":  {"2024-01-02T12:00:00+00:00"},
		"started_before": {"2024-01-04T12:00:00Z"},
		"limit":          {"999"},
		"has_gaps":       {"false"},
	}
	q, err := ParseQuery(values)
	if err != nil {
		t.Fatal(err)
	}
	if q.Limit != maximumLimit || q.Sort != defaultSort {
		t.Fatalf("unexpected defaults/limit: limit=%d sort=%q", q.Limit, q.Sort)
	}
	if q.StartedAfter == nil || q.StartedAfter.Format(time.RFC3339) != "2024-01-02T12:00:00Z" {
		t.Fatalf("started_after not parsed/normalized: %v", q.StartedAfter)
	}
	if q.HasGaps == nil || *q.HasGaps {
		t.Fatalf("has_gaps not parsed: %v", q.HasGaps)
	}

	if q, err = ParseQuery(url.Values{}); err != nil || q.Limit != defaultLimit {
		t.Fatalf("default limit: q=%+v err=%v", q, err)
	}
	if _, err = ParseQuery(url.Values{"limit": {"-1"}}); err == nil {
		t.Fatal("negative limit was accepted")
	}
	if _, err = ParseQuery(url.Values{"started_after": {"yesterday"}}); err == nil {
		t.Fatal("non-RFC3339 date was accepted")
	}
	if _, err = ParseQuery(url.Values{"started_after": {"2024-03-01T00:00:00Z"}, "started_before": {"2024-02-01T00:00:00Z"}}); err == nil {
		t.Fatal("inverted date range was accepted")
	}
}

func TestPageSearchesAcrossFieldsCaseInsensitively(t *testing.T) {
	items := fixtureItems()
	tests := []struct {
		name string
		q    string
		want []string
	}{
		{"title and tags", "cOnCeRt", []string{"c", "z", "a"}},
		{"adapter id", "OWNCAST", []string{"z"}},
		{"adapter name", "other adapter", []string{"b", "a"}},
		{"resource stable id", "STABLE-C", []string{"c"}},
		{"tag", "important", []string{"c", "b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := Page(items, Query{Q: tt.q})
			if err != nil {
				t.Fatal(err)
			}
			if got := ids(result.Items); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got IDs %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSearchCaseFoldPreservesUnicodeBehavior(t *testing.T) {
	for _, input := range []string{"", "Title-42", strings.Repeat("Alpha", 28), strings.Repeat("A", 128), "中文 한글", "Kelvin", "İstanbul", "ABC\xff"} {
		for _, needle := range []string{"", "a", "alpha", "kelvin", "istanbul", "한글", "42", "�"} {
			if containsFold(input, needle) != strings.Contains(strings.ToLower(input), needle) {
				t.Fatalf("fold mismatch for %q, %q", input, needle)
			}
		}
	}
	items := []Item{{ID: "unicode", Title: "München KÜCHE"}, {ID: "ascii", Title: "Adapter Update"}}
	page, err := Page(items, Query{Q: "küche", Limit: 10})
	if err != nil || !reflect.DeepEqual(ids(page.Items), []string{"unicode"}) {
		t.Fatalf("unicode case-insensitive search = %v, %v", ids(page.Items), err)
	}
	page, err = Page(items, Query{Q: "UPdAte", Limit: 10})
	if err != nil || !reflect.DeepEqual(ids(page.Items), []string{"ascii"}) {
		t.Fatalf("ASCII case-insensitive search = %v, %v", ids(page.Items), err)
	}
}

func TestPageAppliesEveryFilterBeforePagination(t *testing.T) {
	base := time.Date(2024, 1, 2, 12, 0, 0, 0, time.UTC)
	trueValue, falseValue := true, false
	tests := []struct {
		name string
		q    Query
		want []string
	}{
		{"state", Query{State: "stopped"}, []string{"b"}},
		{"adapter", Query{Adapter: "owncast"}, []string{"z"}},
		{"resource type", Query{ResourceType: "gamma"}, []string{"c"}},
		{"started after inclusive", Query{StartedAfter: &base}, []string{"b", "z", "c"}},
		{"started before inclusive", Query{StartedBefore: &base}, []string{"a", "b", "z"}},
		{"has gaps", Query{HasGaps: &trueValue}, []string{"b", "z", "c"}},
		{"no gaps", Query{HasGaps: &falseValue}, []string{"a"}},
		{"integrity", Query{Integrity: "degraded"}, []string{"b"}},
		{"tag exact folded", Query{Tag: "CONCERT"}, []string{"z", "c"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.q.Sort = "started_at"
			result, err := Page(fixtureItems(), tt.q)
			if err != nil {
				t.Fatal(err)
			}
			got := ids(result.Items)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
			if result.Total != len(tt.want) {
				t.Fatalf("total=%d, want %d", result.Total, len(tt.want))
			}
		})
	}

	combined, err := Page(fixtureItems(), Query{State: "completed", ResourceType: "alpha", Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if combined.Total != 2 || len(combined.Items) != 1 || combined.NextCursor == "" {
		t.Fatalf("filter should precede pagination: %+v", combined)
	}
}

func TestPageSupportsAllSortDirectionsAndIDTieBreak(t *testing.T) {
	tests := []struct {
		sort string
		want []string
	}{
		{"started_at", []string{"a", "b", "z", "c"}},
		{"-started_at", []string{"c", "b", "z", "a"}},
		{"created_at", []string{"z", "a", "b", "c"}},
		{"-created_at", []string{"c", "b", "a", "z"}},
		{"duration", []string{"z", "a", "b", "c"}},
		{"-duration", []string{"c", "b", "a", "z"}},
		{"size", []string{"c", "z", "b", "a"}},
		{"-size", []string{"a", "b", "z", "c"}},
	}
	for _, tt := range tests {
		t.Run(tt.sort, func(t *testing.T) {
			result, err := Page(fixtureItems(), Query{Sort: tt.sort})
			if err != nil {
				t.Fatal(err)
			}
			if got := ids(result.Items); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func archiveSizeItems() []Item {
	return []Item{
		{ID: "unknown-b", ArchiveSizeBytes: nil},
		{ID: "known-20", ArchiveSizeBytes: ptrInt64(20)},
		{ID: "unknown-a", ArchiveSizeBytes: nil},
		{ID: "known-0", ArchiveSizeBytes: ptrInt64(0)},
		{ID: "known-10", ArchiveSizeBytes: ptrInt64(10)},
	}
}

func TestSizeSortKeepsUnknownLastInBothDirections(t *testing.T) {
	tests := []struct {
		sort string
		want []string
	}{
		{"size", []string{"known-0", "known-10", "known-20", "unknown-a", "unknown-b"}},
		{"-size", []string{"known-20", "known-10", "known-0", "unknown-a", "unknown-b"}},
	}
	for _, test := range tests {
		t.Run(test.sort, func(t *testing.T) {
			result, err := Page(archiveSizeItems(), Query{Sort: test.sort})
			if err != nil {
				t.Fatal(err)
			}
			if got := ids(result.Items); !reflect.DeepEqual(got, test.want) {
				t.Fatalf("got IDs %v, want %v", got, test.want)
			}
		})
	}
}

func TestSizeCursorDistinguishesKnownZeroFromUnknown(t *testing.T) {
	query, err := normalize(Query{Sort: "size", Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	fingerprint, err := filterFingerprint(query)
	if err != nil {
		t.Fatal(err)
	}

	legacyJSON := `{"v":1,"k":"size","x":"0","i":"known-0","f":"` + fingerprint + `"}`
	legacyCursor := base64.RawURLEncoding.EncodeToString([]byte(legacyJSON))
	result, err := Page(archiveSizeItems(), Query{Sort: "size", Limit: 1, Cursor: legacyCursor})
	if err != nil {
		t.Fatalf("legacy known-size cursor rejected: %v", err)
	}
	if got := ids(result.Items); !reflect.DeepEqual(got, []string{"known-10"}) {
		t.Fatalf("legacy zero cursor was treated as unknown: got %v", got)
	}

	unknown := Item{ID: "unknown-a"}
	encoded, err := encodeCursor(unknown, "size", fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	data, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	var cursor cursorData
	if err := json.Unmarshal(data, &cursor); err != nil {
		t.Fatal(err)
	}
	if cursor.Value != "0" || !cursor.Missing {
		t.Fatalf("unknown cursor must mark missing zero distinctly: %+v", cursor)
	}

	known, err := encodeCursor(Item{ID: "known-0", ArchiveSizeBytes: ptrInt64(0)}, "size", fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	knownData, err := base64.RawURLEncoding.DecodeString(known)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(knownData), `"m"`) {
		t.Fatalf("known-size cursor changed legacy representation: %s", knownData)
	}
}

func TestSizeCursorPaginationHasNoDuplicatesOrSkips(t *testing.T) {
	items := archiveSizeItems()
	for _, sortKey := range []string{"size", "-size"} {
		sortKey := sortKey
		full, err := Page(items, Query{Sort: sortKey, Limit: maximumLimit})
		if err != nil {
			t.Fatal(err)
		}
		want := ids(full.Items)
		for _, limit := range []int{1, 2} {
			limit := limit
			t.Run(sortKey+"/limit="+strconv.Itoa(limit), func(t *testing.T) {
				query := Query{Sort: sortKey, Limit: limit}
				var got []string
				for pageCount := 0; ; pageCount++ {
					if pageCount > len(items) {
						t.Fatal("cursor pagination did not terminate")
					}
					page, err := Page(items, query)
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, ids(page.Items)...)
					if page.NextCursor == "" {
						break
					}
					query.Cursor = page.NextCursor
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("paged IDs %v, want %v", got, want)
				}
			})
		}
	}
}

func referencePage(items []Item, query Query) (Result, error) {
	q, err := normalize(query)
	if err != nil {
		return Result{}, err
	}
	fingerprint, err := filterFingerprint(q)
	if err != nil {
		return Result{}, err
	}
	var cursor *cursorData
	if q.Cursor != "" {
		cursor, err = decodeCursor(q.Cursor)
		if err != nil {
			return Result{}, err
		}
		if cursor.Version != 1 || cursor.Fingerprint != fingerprint || cursor.Key != validSorts[q.Sort] {
			return Result{}, fmt.Errorf("%w: cursor does not match query", errInvalidQuery)
		}
	}
	filtered := make([]Item, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	needle := strings.ToLower(q.Q)
	for _, item := range items {
		if item.ID == "" {
			return Result{}, fmt.Errorf("%w: item ID is required", errInvalidQuery)
		}
		if _, ok := seen[item.ID]; ok {
			return Result{}, fmt.Errorf("%w: duplicate item ID", errInvalidQuery)
		}
		seen[item.ID] = struct{}{}
		if err := validateItem(&item); err != nil {
			return Result{}, err
		}
		if matches(&item, &q, needle) {
			filtered = append(filtered, item)
		}
	}
	total := len(filtered)
	sortItems(filtered, q.Sort)
	start := 0
	if cursor != nil {
		anchor, err := cursorItem(*cursor, q.Sort)
		if err != nil {
			return Result{}, err
		}
		for start < len(filtered) && compare(filtered[start], anchor, q.Sort) <= 0 {
			start++
		}
	}
	end := min(start+q.Limit, len(filtered))
	pageItems := append([]Item(nil), filtered[start:end]...)
	next := ""
	if end < len(filtered) && len(pageItems) > 0 {
		next, err = encodeCursor(pageItems[len(pageItems)-1], q.Sort, fingerprint)
		if err != nil {
			return Result{}, err
		}
	}
	return Result{Items: pageItems, NextCursor: next, Total: total}, nil
}

func TestPageMatchesFullSortReferenceAcrossFiltersAndCursors(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	items := benchmarkItems(503)
	for i := range items {
		items[i].DurationSeconds = float64(rng.Intn(30))
		items[i].StartedAt = items[i].StartedAt.Truncate(10 * time.Minute)
		items[i].CreatedAt = items[i].CreatedAt.Truncate(10 * time.Minute)
		if i%7 == 0 {
			items[i].ArchiveSizeBytes = nil
		}
		if i%2 == 0 {
			items[i].Source = &sourceinfo.Source{ChannelKey: "channel-a", BroadcastKey: "broadcast-a", ChannelName: "Alpha"}
		} else {
			items[i].Source = &sourceinfo.Source{ChannelKey: "channel-b", BroadcastKey: "broadcast-b", ChannelName: "Beta"}
		}
		if i%5 == 0 {
			items[i].State = "stopped"
		}
		if i%3 == 0 {
			items[i].Tags = []string{"target", "concert"}
		}
	}
	original := append([]Item(nil), items...)
	queries := []Query{
		{Sort: "started_at", Limit: 17}, {Sort: "-started_at", Limit: 7},
		{Sort: "created_at", Limit: 13}, {Sort: "-created_at", Limit: 19},
		{Sort: "duration", Limit: 11}, {Sort: "-duration", Limit: 23},
		{Sort: "size", Limit: 9}, {Sort: "-size", Limit: 8},
		{Sort: "-started_at", Limit: 5, Channel: "channel-a"},
		{Sort: "created_at", Limit: 6, Broadcast: "broadcast-b"},
		{Sort: "duration", Limit: 3, Q: "TARGET", State: "stopped"},
		{Sort: "size", Limit: 4, Adapter: "adapter", Tag: "CONCERT"},
	}
	for _, initial := range queries {
		query := initial
		for pageIndex := 0; pageIndex < 12; pageIndex++ {
			want, wantErr := referencePage(items, query)
			got, gotErr := Page(items, query)
			if (wantErr != nil) != (gotErr != nil) || wantErr == nil && !reflect.DeepEqual(got, want) {
				t.Fatalf("query %+v page %d differs from reference\n got: %+v (%v)\nwant: %+v (%v)", initial, pageIndex, got, gotErr, want, wantErr)
			}
			if gotErr != nil || got.NextCursor == "" {
				break
			}
			query.Cursor = got.NextCursor
			if pageIndex%2 == 0 {
				query.Limit = (query.Limit % 20) + 1
			}
		}
	}
	if !reflect.DeepEqual(items, original) {
		t.Fatal("Page modified input items")
	}
}

func TestPageReverseOrderedInputMatchesFullSortReference(t *testing.T) {
	items := benchmarkItems(257)
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range items {
		items[i].StartedAt = base.Add(time.Duration(i) * time.Second)
	}
	query := Query{Limit: 7}
	for pageIndex := 0; pageIndex < 8; pageIndex++ {
		want, wantErr := referencePage(items, query)
		got, gotErr := Page(items, query)
		if (wantErr != nil) != (gotErr != nil) || wantErr == nil && !reflect.DeepEqual(got, want) {
			t.Fatalf("reverse-order page %d differs\n got: %+v (%v)\nwant: %+v (%v)", pageIndex, got, gotErr, want, wantErr)
		}
		if gotErr != nil || got.NextCursor == "" {
			break
		}
		query.Cursor = got.NextCursor
	}
}

func TestWrappedSuffixPromotesToHeapWhenInputOrderChanges(t *testing.T) {
	for _, pivot := range []int{3, 8, 9, 128, 249, 256} {
		items := benchmarkItems(257)
		base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		for i := range items {
			items[i].StartedAt = base.Add(time.Duration(i) * time.Second)
		}
		items[pivot].StartedAt = base
		q := Query{Limit: 7}
		for {
			want, err := referencePage(items, q)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Page(items, q)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("mismatch at pivot %d, %v, got %v want %v", pivot, err, ids(got.Items), ids(want.Items))
			}
			if got.NextCursor == "" {
				break
			}
			q.Cursor = got.NextCursor
		}
	}
}

func TestCursorPagesHaveNoDuplicatesOrSkips(t *testing.T) {
	items := fixtureItems()
	query := Query{Sort: "started_at", Limit: 2}
	var got []string
	for {
		result, err := Page(items, query)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ids(result.Items)...)
		if result.NextCursor == "" {
			break
		}
		query.Cursor = result.NextCursor
		// The cursor represents ordering/filter state, not page size.
		query.Limit = 1
	}
	want := []string{"a", "b", "z", "c"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("paged IDs %v, want %v", got, want)
	}
}

func TestCursorRejectsFilterMismatchAndMalformedInput(t *testing.T) {
	first, err := Page(fixtureItems(), Query{Sort: "size", Limit: 1, Adapter: "other"})
	if err != nil {
		t.Fatal(err)
	}
	if first.NextCursor == "" {
		t.Fatal("expected continuation cursor")
	}
	if _, err := Page(fixtureItems(), Query{Sort: "size", Adapter: "third", Cursor: first.NextCursor}); err == nil {
		t.Fatal("cursor/filter mismatch was accepted")
	}
	if _, err := Page(fixtureItems(), Query{Sort: "-size", Adapter: "other", Cursor: first.NextCursor}); err == nil {
		t.Fatal("cursor/sort mismatch was accepted")
	}
	for _, malformed := range []string{"!", base64String(`{"v":1}`), strings.Repeat("a", maxCursorLen+1)} {
		if _, err := Page(fixtureItems(), Query{Cursor: malformed}); err == nil {
			t.Fatalf("malformed cursor %q was accepted", malformed)
		}
	}
}

func TestPageEmptySetAndLimitBounds(t *testing.T) {
	result, err := Page(nil, Query{})
	if err != nil {
		t.Fatal(err)
	}
	if result.Total != 0 || len(result.Items) != 0 || result.NextCursor != "" {
		t.Fatalf("unexpected empty result: %+v", result)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"items":[]`) {
		t.Fatalf("empty items must encode as an array: %s", encoded)
	}
	result, err = Page(fixtureItems(), Query{Limit: maximumLimit + 1})
	if err != nil || len(result.Items) != 4 {
		t.Fatalf("large limit should clamp: result=%+v err=%v", result, err)
	}
	if _, err := Page(fixtureItems(), Query{Limit: -1}); err == nil {
		t.Fatal("negative limit was accepted")
	}
	if _, err := Page([]Item{{ID: "duplicate"}, {ID: "duplicate"}}, Query{}); err == nil {
		t.Fatal("duplicate IDs were accepted")
	}
}

func TestPageStillRejectsDuplicateIDsOutsideCurrentFilterAndCursor(t *testing.T) {
	items := []Item{{ID: "same", State: "stopped"}, {ID: "same", State: "active"}}
	if _, err := Page(items, Query{State: "missing"}); err == nil {
		t.Fatal("duplicate IDs outside the filter were accepted")
	}
	first, err := Page([]Item{{ID: "a", State: "after"}, {ID: "b", State: "after"}}, Query{State: "after", Limit: 1})
	if err != nil || first.NextCursor == "" {
		t.Fatalf("prepare cursor: page=%+v err=%v", first, err)
	}
	items = []Item{{ID: "same", State: "before"}, {ID: "same", State: "before"}}
	if _, err := Page(items, Query{State: "after", Cursor: first.NextCursor}); err == nil {
		t.Fatal("duplicate IDs before the cursor and outside the filter were accepted")
	}
}

func TestPagePreservesItemValidationBeforeMalformedCursorValue(t *testing.T) {
	fingerprint, err := filterFingerprint(Query{Sort: "duration"})
	if err != nil {
		t.Fatal(err)
	}
	malformed, err := encodeCursor(Item{ID: "anchor", DurationSeconds: 1}, "duration", fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	data, err := base64.RawURLEncoding.DecodeString(malformed)
	if err != nil {
		t.Fatal(err)
	}
	var cursor cursorData
	if err := json.Unmarshal(data, &cursor); err != nil {
		t.Fatal(err)
	}
	cursor.Value = "NaN"
	data, err = json.Marshal(cursor)
	if err != nil {
		t.Fatal(err)
	}
	malformed = base64.RawURLEncoding.EncodeToString(data)
	if _, err := NewSelection(Query{Sort: "duration", Cursor: malformed}, true); err == nil {
		t.Fatal("streaming query accepted an invalid sort value before reading storage")
	}
	_, err = Page([]Item{{ID: "invalid", DurationSeconds: -1}}, Query{Sort: "duration", Cursor: malformed})
	if err == nil || !strings.Contains(err.Error(), "invalid duration summary") {
		t.Fatalf("error precedence = %v, want item validation before malformed cursor value", err)
	}
}

func TestParseQueryRejectsUnknownRepeatedAndOversizedFilters(t *testing.T) {
	tests := []struct {
		name   string
		values url.Values
	}{
		{"unknown", url.Values{"debug": {"true"}}},
		{"repeated q", url.Values{"q": {"first", "second"}}},
		{"oversized search", url.Values{"q": {strings.Repeat("x", maxSearchLen+1)}}},
		{"oversized adapter", url.Values{"adapter": {strings.Repeat("x", maxFilterLen+1)}}},
		{"control character", url.Values{"tag": {"safe\nunsafe"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := ParseQuery(tt.values); err == nil {
				t.Fatal("invalid query was accepted")
			}
		})
	}
}

func TestPageRejectsOversizedDirectQuery(t *testing.T) {
	if _, err := Page(fixtureItems(), Query{Q: strings.Repeat("x", maxSearchLen+1)}); err == nil {
		t.Fatal("oversized direct query was accepted")
	}
}

func ids(items []Item) []string {
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, item.ID)
	}
	return out
}

// base64String produces a URL-safe cursor-shaped value for malformed-payload tests.
func base64String(value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(value))
}

func TestStreamingSelectionRetainsOnlyCandidatesAndRejectsReorderedIDs(t *testing.T) {
	items := benchmarkItems(1198)
	for i := range items {
		items[i].ID = fmt.Sprintf("%08d", i)
	}
	for _, sortKey := range []string{"duration", "-duration", "-started_at", "started_at"} {
		query := Query{Sort: sortKey, Limit: 9}
		for page := 0; page < 4; page++ {
			selector, err := NewSelection(query, true)
			if err != nil {
				t.Fatal(err)
			}
			held := map[string]bool{}
			var reused Item
			for _, item := range items {
				reused = item
				kept, evicted, err := selector.Offer(&reused)
				if err != nil {
					t.Fatal(err)
				}
				if evicted != "" {
					if !held[evicted] {
						t.Fatal("unrecognized eviction")
					}
					delete(held, evicted)
				}
				if kept {
					held[item.ID] = true
				}
				if len(held) > query.Limit+1 {
					t.Fatal("retained more than the page and lookahead")
				}
			}
			got, err := selector.Finish()
			want, refErr := referencePage(items, query)
			if err != nil || refErr != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("order %q page %d differs: %v, %v", sortKey, page, err, refErr)
			}
			for _, item := range got.Items {
				if !held[item.ID] {
					t.Fatal("page item has no retained summary")
				}
			}
			query.Cursor = got.NextCursor
		}
	}
	s, _ := NewSelection(Query{}, true)
	s.ReserveIDs(len(items))
	_, _, _ = s.Offer(&items[1])
	if _, _, err := s.Offer(&items[0]); err == nil {
		t.Fatal("reversal should invalidate ordered input")
	}
	unordered, err := NewSelection(Query{}, false)
	if err != nil {
		t.Fatal(err)
	}
	unordered.ReserveIDs(len(items))
	if _, _, err = unordered.Offer(&items[0]); err != nil {
		t.Fatal(err)
	}
	unordered.ReserveIDs(len(items) * 2)
	if _, _, err = unordered.Offer(&items[0]); err == nil {
		t.Fatal("resizing must not lose duplicate detection")
	}
}
