package adapterhost

import (
	"bytes"
	"testing"

	"github.com/integrated-recorder/core/internal/adapterproto"
)

func TestMediaPullRequiresExactPositionAndBoundedProgress(t *testing.T) {
	var dst [2]byte
	for _, raw := range []string{
		`{"data":"AQ==","eof":false}`, `{"offset":1,"data":"AQ==","eof":false}`,
		`{"offset":0,"data":"AQ=="}`, `{"offset":0,"data":"AAAA","eof":true}`,
		`{"offset":0,"data":"","eof":false}`, `{"offset":0,"eof":null}`,
		`{"offset":0,"data":"AB==","eof":false}`, `{"offset":0,"data":[1],"eof":true}`,
		`{"offset":0,"data":"AA==","eof":true,"unexpected":true}`,
		`{"offset":1,"offset":0,"data":"AA==","eof":true}`,
		`{"offset":0,"data":"AA==","data":"AQ==","eof":true}`,
		`{"offset":0,"eof":false,"eof":true}`,
		`{"OFFSET":0,"eof":true}`, `{"offset":0,"data":null,"eof":true}`,
		`{"offset":0,"eof":true}{}`,
	} {
		if _, _, err := decodeMediaRead([]byte(raw), 0, dst[:]); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
	n, end, err := decodeMediaRead([]byte(`{"offset":13,"data":"AUc=","eof":true}`), 13, dst[:])
	if err != nil || n != 2 || !end || !bytes.Equal(dst[:], []byte{1, 71}) {
		t.Fatal("lost final response bytes")
	}
	n, end, err = decodeMediaRead([]byte(`{"offset":15,"eof":true}`), 15, dst[:])
	if err != nil || n != 0 || !end {
		t.Fatal("rejected explicit end")
	}
}

func TestMediaProducerRequiresCapabilityAndExclusiveOpaqueRef(t *testing.T) {
	d := adapterproto.Descriptor{MediaTypes: []string{"stream", "packet_stream", "mpegts", "hls"}, Capabilities: []string{"resolve"}}
	m := adapterproto.MediaSource{Type: "stream", StreamRef: "token-01.A~z_"}
	if validateMediaForDescriptor(d, m) == nil {
		t.Fatal("missing capability accepted")
	}
	d.Capabilities = append(d.Capabilities, adapterproto.CapabilityMediaStream)
	if err := validateMediaForDescriptor(d, m); err != nil {
		t.Fatal(err)
	}
	for _, v := range []adapterproto.MediaSource{
		{Type: "stream"}, {Type: "stream", ManifestURL: "https://example.org/media", StreamRef: m.StreamRef},
		{Type: "hls", StreamRef: m.StreamRef}, {Type: "stream", StreamRef: "/tmp/path"},
		{Type: "stream", StreamRef: "https://example.org"}, {Type: "stream", StreamRef: m.StreamRef, Headers: map[string]string{"Authorization": "x"}},
		{Type: "packet_stream", StreamRef: m.StreamRef, ArchivePolicy: &adapterproto.ArchivePolicy{SourceURI: "public"}},
		{Type: "mpegts", StreamRef: m.StreamRef, RequestPolicy: &adapterproto.RequestPolicy{}},
	} {
		if validateMediaForDescriptor(d, v) == nil {
			t.Fatalf("invalid source accepted, type %s", v.Type)
		}
	}
}
