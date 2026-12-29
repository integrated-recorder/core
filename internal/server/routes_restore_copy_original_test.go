package server

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/archiveindex"
	"github.com/integrated-recorder/core/internal/archivesnapshot"
	"github.com/integrated-recorder/core/internal/authority"
	"github.com/integrated-recorder/core/internal/cryptoarchive"
	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/replication"
)

type restoreOriginalTestAuthorizer struct{}

func (restoreOriginalTestAuthorizer) Authorize(context.Context, string, string, string, string, authority.Principal, []authority.SignedGrant, time.Time) error {
	return nil
}

func TestRestoredOriginalDownloadAndList(t *testing.T) {
	for _, tc := range []struct {
		kind  domain.UnitKind
		track string
	}{
		{domain.UnitBytes, "main"}, {domain.UnitBytes, "multi"}, {domain.UnitBytes, "audio"},
		{domain.UnitPackets, "main"}, {domain.UnitMPEGTS, "main"}, {domain.UnitSegment, "main"},
	} {
		kind := tc.kind
		t.Run(string(kind)+"-unit-"+tc.track, func(t *testing.T) {
			ctx := context.Background()
			session, err := archiveindex.NewSessionIdentity("restored-original-test", "test", nil, "broadcast")
			if err != nil {
				t.Fatal(err)
			}
			inventory, err := archiveindex.NewInventory("restored-original-test", session)
			if err != nil {
				t.Fatal(err)
			}
			source := restoreRouteSource{}
			parts := [][]byte{[]byte("first extent"), []byte("second extent")}
			var offset uint64
			for i, data := range parts {
				coordinate := archiveindex.Coordinate{SessionID: session.ID, TrackID: "main", SourceEpoch: 1, Sequence: uint64(i + 1), Kind: archiveindex.ObjectMedia, UnitKind: kind, StreamOffset: offset}
				if tc.track == "audio" {
					coordinate.TrackID = "audio"
				} else if tc.track == "multi" && i == 1 {
					coordinate.TrackID, coordinate.Sequence, coordinate.StreamOffset = "audio", 1, 0
				}
				duration := 0.0
				if kind.HLSPlayable() {
					duration = 2
				}
				digest := sha256.Sum256(data)
				if _, err := archiveindex.ApplyClaim(&inventory, archiveindex.ClaimInput{
					Coordinate: coordinate, ClaimID: string(rune('a' + i)), Source: archiveindex.ClaimLiveOrigin,
					AcquiredAt: time.Unix(1700000000, 0).UTC(), PayloadPath: "private/unit",
					Size: int64(len(data)), SHA256: hex.EncodeToString(digest[:]), Verification: archiveindex.VerificationVerified, Duration: duration,
				}); err != nil {
					t.Fatal(err)
				}
				source[coordinate] = data
				if kind != domain.UnitSegment {
					offset += uint64(len(data))
				}
			}
			snapshot, err := archivesnapshot.Build(inventory, 1, "")
			if err != nil {
				t.Fatal(err)
			}
			cipher, err := replication.Open(filepath.Join(t.TempDir(), "cipher"))
			if err != nil {
				t.Fatal(err)
			}
			copies, err := replication.OpenRestoreCopyStore(filepath.Join(t.TempDir(), "copies"))
			if err != nil {
				t.Fatal(err)
			}
			dek, err := cryptoarchive.NewDEK()
			if err != nil {
				t.Fatal(err)
			}
			defer dek.Destroy()
			auth := replication.Authorization{SubjectID: "subject", Actor: authority.Principal{Kind: authority.PrincipalNode, ID: "node"}, Chain: []authority.SignedGrant{{}}, Verifier: restoreOriginalTestAuthorizer{}}
			bundle, err := cipher.EncryptSnapshot(ctx, snapshot, source, dek, 1, auth)
			if err != nil {
				t.Fatal(err)
			}
			copy, err := copies.Restore(ctx, cipher, snapshot, bundle, dek, auth)
			if err != nil {
				t.Fatal(err)
			}
			s := &Server{restoreCopies: copies}
			list := httptest.NewRecorder()
			s.restoredCopiesList(list, httptest.NewRequest(http.MethodGet, "/api/restored-archives", nil))
			var response struct {
				Archives []restoredCopyView `json:"restored_archives"`
			}
			if list.Code != http.StatusOK || json.Unmarshal(list.Body.Bytes(), &response) != nil || len(response.Archives) != 1 {
				t.Fatalf("list: %d %s", list.Code, list.Body.String())
			}
			request := httptest.NewRequest(http.MethodGet, "/api/restored-archives/"+copy.RecordingID+"/original", nil)
			request.SetPathValue("recordingID", copy.RecordingID)
			download := httptest.NewRecorder()
			s.restoredCopyOriginal(download, request)
			if kind == domain.UnitSegment {
				if response.Archives[0].OriginalURL != "" || download.Code != http.StatusNotFound {
					t.Fatalf("legacy original advertised or served: %+v %d", response.Archives, download.Code)
				}
				return
			}
			if !strings.HasSuffix(response.Archives[0].OriginalURL, "/original") || download.Code != http.StatusOK ||
				download.Header().Get("X-Content-Type-Options") != "nosniff" ||
				download.Header().Get("Cache-Control") != "private, no-store" ||
				!strings.HasPrefix(download.Header().Get("Content-Disposition"), "attachment;") {
				t.Fatalf("native download: list=%+v status=%d headers=%v bytes=%q", response.Archives, download.Code, download.Header(), download.Body.Bytes())
			}
			if tc.track == "main" {
				if !bytes.Equal(download.Body.Bytes(), bytes.Join(parts, nil)) || download.Header().Get("Content-Type") != "application/octet-stream" {
					t.Fatal("single-track original was changed")
				}
				return
			}
			originals, err := zip.NewReader(bytes.NewReader(download.Body.Bytes()), int64(download.Body.Len()))
			expected := [][]byte{parts[1], parts[0]}
			if tc.track == "audio" {
				expected = [][]byte{bytes.Join(parts, nil)}
			}
			if err != nil || download.Header().Get("Content-Type") != "application/zip" || len(originals.File) != len(expected) {
				t.Fatalf("missing multi-track bundle: %v", err)
			}
			for i, entry := range originals.File {
				file, err := entry.Open()
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(file)
				closeErr := file.Close()
				if err != nil || closeErr != nil || entry.Name != []string{"audio.bin", "main.bin"}[i] ||
					entry.Method != zip.Store || !bytes.Equal(got, expected[i]) {
					t.Fatalf("wrong bytes or order in restored entry %d", i)
				}
			}
		})
	}
}
