package acquire_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"time"

	"github.com/pion/webrtc/v4"
)

// Runs exclusively inside the test adapter process. Pion, ICE and the
// source-specific framing never become dependencies of the canonical writer.
// Both peers use only loopback UDP, without STUN/TURN or external signaling.
type loopbackRTP struct {
	sender, receiver *webrtc.PeerConnection
	source           *webrtc.TrackLocalStaticRTP
	tracks           chan *webrtc.TrackRemote
	remote           *webrtc.TrackRemote
	sequence         uint16
}

func (p *loopbackRTP) close() {
	if p.sender != nil {
		_ = p.sender.Close()
	}
	if p.receiver != nil {
		_ = p.receiver.Close()
	}
}

func (p *loopbackRTP) start() error {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	var settings webrtc.SettingEngine
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetIPFilter(func(ip net.IP) bool { return ip.IsLoopback() })
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	var err error
	p.sender, err = api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return err
	}
	p.receiver, err = api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return err
	}
	p.tracks = make(chan *webrtc.TrackRemote, 1)
	p.receiver.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) { p.tracks <- track })
	connected := make(chan struct{}, 1)
	p.sender.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		if state == webrtc.PeerConnectionStateConnected {
			select {
			case connected <- struct{}{}:
			default:
			}
		}
	})
	p.source, err = webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus}, "audio", "test")
	if err != nil {
		return err
	}
	if _, err = p.sender.AddTrack(p.source); err != nil {
		return err
	}
	transfer := func(from, to *webrtc.PeerConnection, sdp webrtc.SessionDescription) error {
		done := webrtc.GatheringCompletePromise(from)
		if err := from.SetLocalDescription(sdp); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
		}
		return to.SetRemoteDescription(*from.LocalDescription())
	}
	offer, err := p.sender.CreateOffer(nil)
	if err != nil {
		return err
	}
	if err = transfer(p.sender, p.receiver, offer); err != nil {
		return err
	}
	answer, err := p.receiver.CreateAnswer(nil)
	if err != nil {
		return err
	}
	if err = transfer(p.receiver, p.sender, answer); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-connected:
		return nil
	}
}

const loopbackPacketCount = 24

func (p *loopbackRTP) next() ([]byte, error) {
	p.sequence++
	packet := []byte{0x80, 111, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xf8, 0xff, 0xfe} // 20 ms of Opus silence
	binary.BigEndian.PutUint16(packet[2:], p.sequence)
	binary.BigEndian.PutUint32(packet[4:], uint32(p.sequence)*960)
	if _, err := p.source.Write(packet); err != nil {
		return nil, err
	}
	if p.remote == nil {
		select {
		case p.remote = <-p.tracks:
		case <-time.After(3 * time.Second):
			return nil, context.DeadlineExceeded
		}
	}
	if err := p.remote.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return nil, err
	}
	var wire [1600]byte
	n, _, err := p.remote.Read(wire[2:])
	if err != nil {
		return nil, err
	}
	if n < 15 || !bytes.Equal(wire[4:10], packet[2:8]) || !bytes.Equal(wire[2+n-3:n+2], packet[12:]) {
		return nil, errors.New("unexpected WebRTC payload")
	}
	binary.BigEndian.PutUint16(wire[:2], uint16(n))
	return wire[:n+2], nil
}
