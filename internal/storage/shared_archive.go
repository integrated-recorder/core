package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/integrated-recorder/core/internal/storageproto"
)

var errSharedArchive = errors.New("archive identity could not be verified")

const adoptionPrefix = "recordings/.ir-adoption-"
const adoptionMarker = "integrated-recorder/archive-adoption/v1\x00"

// VerifySharedArchive checks storage.local's two physical key spaces. It is
// only valid for mutually trusted implementations of the same layout. A copy
// with identical old files must fail: fresh random writes must cross both
// ways. No recording ID, metadata, payload or deletion record is modified.
func VerifySharedArchive(ctx context.Context, source, target PhysicalObjectStore) error {
	if ctx == nil || source == nil || target == nil {
		return errSharedArchive
	}
	for _, prefix := range []string{adoptionPrefix, providerProbePrefix} {
		if err := checkVisibility(ctx, source, target, prefix); err != nil {
			return err
		}
		if err := checkVisibility(ctx, target, source, prefix); err != nil {
			return err
		}
	}
	// A shared top level can still hide nested recordings or deletion
	// records through permissions or export boundaries. Check the index
	// with the same projection used by the recording catalog.
	left, err := archiveIndexDigest(ctx, source)
	if err != nil {
		return errSharedArchive
	}
	right, err := archiveIndexDigest(ctx, target)
	if err != nil || left != right {
		return errSharedArchive
	}
	if err := cleanupAdoptionMarkers(ctx, source); err != nil {
		return errSharedArchive
	}
	return ctx.Err()
}

// Hash an ordered stream of recording headers and tombstones, using bounded
// page memory. The two trusted providers calculate SHA-256 on Stat. Do not
// rescan every segment on a multi-terabyte archive during a live handoff.
func archiveIndexDigest(ctx context.Context, objects PhysicalObjectStore) ([sha256.Size]byte, error) {
	b := ObjectStoreArchiveBackend{objects: objects}
	hash := sha256.New()
	for _, prefix := range []string{"recordings/", deletionMarkerPrefix} {
		err := b.walkPagesUnbounded(storageproto.WithRecordingRoots(ctx), prefix, func(item PhysicalObjectInfo) error {
			if prefix == "recordings/" {
				if _, ok := recordingIDFromRootKey(item.Key); !ok {
					return nil
				}
			}
			info, err := b.stat(ctx, item.Key)
			if err != nil || info.Size != item.Size || info.SHA256 == "" {
				return errSharedArchive
			}
			fmt.Fprintf(hash, "%s\x00%d\x00%s\n", info.Key, info.Size, info.SHA256)
			return nil
		})
		if err != nil {
			return [sha256.Size]byte{}, err
		}
	}
	return [sha256.Size]byte(hash.Sum(nil)), nil
}

// A killed Host can leave a challenge before the deferred delete runs.
// Recover only content-addressed markers with the exact version and size
// on a verified shared root. Never delete arbitrary dotfiles by prefix.
func cleanupAdoptionMarkers(ctx context.Context, objects PhysicalObjectStore) error {
	b := ObjectStoreArchiveBackend{objects: objects}
	const size = int64(len(adoptionMarker) + 32)
	page, err := b.listPage(ctx, adoptionPrefix, "", providerProbeMaxResidue)
	if err != nil || page.NextCursor != "" {
		return errSharedArchive
	}
	for _, item := range page.Items {
		digest := strings.TrimPrefix(item.Key, adoptionPrefix)
		if item.Size != size || !validLowerDigest(digest) {
			continue
		}
		data, _, err := b.readObject(ctx, item.Key, size)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		if !bytes.HasPrefix(data, []byte(adoptionMarker)) || digest != hex.EncodeToString(sum[:]) {
			continue
		}
		if err := objects.Delete(ctx, item.Key); err != nil {
			return err
		}
		if _, err := objects.Stat(ctx, item.Key); !errors.Is(err, ErrObjectNotFound) {
			return errSharedArchive
		}
	}
	return nil
}

func checkVisibility(ctx context.Context, writer, reader PhysicalObjectStore, prefix string) (result error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return errSharedArchive
	}
	value := append([]byte(adoptionMarker), nonce[:]...)
	digest := sha256.Sum256(value)
	key := prefix + hex.EncodeToString(digest[:])
	if _, err := writer.Stat(ctx, key); !errors.Is(err, ErrObjectNotFound) {
		return errSharedArchive
	}
	size := int64(len(value))
	valid := func(info PhysicalObjectInfo) bool {
		return info.Key == key && info.Size == size && info.SHA256 == hex.EncodeToString(digest[:])
	}
	// A lost response can still mean Put committed. Only remove the exact
	// challenge this request wrote. Cleanup failure must also abort adoption.
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		info, err := writer.Stat(cleanup, key)
		if err != nil || !valid(info) || writer.Delete(cleanup, key) != nil {
			result = errSharedArchive
			return
		}
		if _, err = writer.Stat(cleanup, key); !errors.Is(err, ErrObjectNotFound) {
			result = errSharedArchive
		}
	}()
	info, err := writer.Put(ctx, key, bytes.NewReader(value), size)
	if err != nil || !valid(info) {
		return errSharedArchive
	}
	stream, observed, err := reader.Open(ctx, key)
	if err != nil || stream == nil {
		return errSharedArchive
	}
	data, err := io.ReadAll(io.LimitReader(stream, size+1))
	if closeErr := stream.Close(); err != nil || closeErr != nil || !valid(observed) || !bytes.Equal(data, value) {
		return errSharedArchive
	}
	return nil
}
