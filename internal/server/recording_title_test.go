package server

import (
	"testing"
	"time"

	"github.com/integrated-recorder/core/internal/domain"
	"github.com/integrated-recorder/core/internal/sourceinfo"
)

func TestLegacyRecordingTitleProjectionDoesNotMutateArchive(t *testing.T) {
	at := time.Date(2026, 12, 27, 21, 49, 0, 0, time.Local)
	r := &domain.Recording{ID: "legacy", Title: "  ", AdapterID: "hls", StartedAt: at}
	src := &sourceinfo.Source{Title: "Broadcast", ChannelName: "Channel"}
	if got := recordingDisplayTitle(r, src); got != "Broadcast" {
		t.Fatal(got)
	}
	if got := recordingDisplayTitle(r, &sourceinfo.Source{ChannelName: "Channel"}); got != "Channel" {
		t.Fatal(got)
	}
	if got := detail(r).Recording.Title; got != "HLS · 2026-12-27 21:49" {
		t.Fatal(got)
	}
	if r.ID != "legacy" || r.Title != "  " {
		t.Fatal("archive was modified")
	}
}
