package server

import (
	"context"
	"errors"
	"time"

	"github.com/integrated-recorder/core/internal/identitywitness"
)

var errIdentityWitnessPublisherUnavailable = errors.New("identity witness publisher is unavailable")

// publishWitnessHistory makes a public signed authority history durable at a
// witness quorum before the new head can pass later freshness checks. The
// client receives only public signed history and returns sanitized errors.
func (s *Server) publishWitnessHistory(ctx context.Context, kind identitywitness.SubjectKind, subjectID, sequence, headHash string, body []byte) ([]identitywitness.Status, error) {
	if s == nil || s.identityWitness == nil || ctx == nil {
		return nil, errIdentityWitnessPublisherUnavailable
	}
	publisher, ok := s.identityWitness.(identitywitness.HistoryPublisher)
	if !ok {
		return nil, errIdentityWitnessPublisherUnavailable
	}
	return publisher.PublishHistory(ctx, kind, subjectID, sequence, headHash, body, time.Now().UTC())
}
