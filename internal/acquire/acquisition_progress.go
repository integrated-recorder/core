package acquire

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

type acquisitionAttemptKey struct{}
type acquisitionProgressKey struct{ recording, actor string }
type acquisitionProgress struct {
	attempt    string
	total      int64
	received   atomic.Int64
	lastNotice atomic.Int64
}

var acquisitionProgressRegistry sync.Map
var acquisitionProgressSerial atomic.Uint64

func withAcquisitionAttempt(ctx context.Context, actorID string) context.Context {
	return context.WithValue(ctx, acquisitionAttemptKey{}, actorID)
}

// enrichAcquisitionActor copies a consistent attempt's counters into a snapshot.
// A zero total denotes an unknown response length.
func enrichAcquisitionActor(recordingID string, actor *AcquisitionFlowActor) {
	if actor == nil {
		return
	}
	value, ok := acquisitionProgressRegistry.Load(acquisitionProgressKey{recordingID, actor.ActorID})
	if !ok {
		return
	}
	p := value.(*acquisitionProgress)
	actor.ReceivedBytes = p.received.Load()
	actor.TotalBytes = p.total
	actor.AttemptID = p.attempt
}

// trackAcquisitionBody wraps the actual response reader. Each response gets
// fresh counters, including retries and initialization requests.
func trackAcquisitionBody(ctx context.Context, recordingID string, body io.Reader, total int64) (io.Reader, func()) {
	actorID, _ := ctx.Value(acquisitionAttemptKey{}).(string)
	if actorID == "" {
		return body, func() {}
	}
	key := acquisitionProgressKey{recordingID, actorID}
	if total < 0 {
		total = 0
	}
	p := &acquisitionProgress{total: total, attempt: fmt.Sprintf("%s:%d", actorID, acquisitionProgressSerial.Add(1))}
	acquisitionProgressRegistry.Store(key, p)
	notifyAcquisitionProgress(recordingID)
	return &acquisitionProgressReader{reader: body, progress: p, recordingID: recordingID}, func() {
		notifyAcquisitionProgress(recordingID)
	}
}

// clearAcquisitionProgress releases the counters when the actor relinquishes
// its worker. Actor IDs are unique for the lifetime of a recording.
func clearAcquisitionProgress(recordingID, actorID string) {
	if actorID != "" {
		acquisitionProgressRegistry.Delete(acquisitionProgressKey{recordingID, actorID})
	}
}

type acquisitionProgressReader struct {
	reader      io.Reader
	progress    *acquisitionProgress
	recordingID string
}

func (r *acquisitionProgressReader) Read(buf []byte) (int, error) {
	n, err := r.reader.Read(buf)
	if n > 0 {
		r.progress.received.Add(int64(n))
		now := time.Now().UnixNano()
		last := r.progress.lastNotice.Load()
		if (last == 0 || now-last >= int64(80*time.Millisecond)) && r.progress.lastNotice.CompareAndSwap(last, now) {
			notifyAcquisitionProgress(r.recordingID)
		}
	}
	return n, err
}
