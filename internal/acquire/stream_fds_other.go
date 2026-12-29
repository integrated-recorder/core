//go:build !linux && !darwin

package acquire

import (
	"context"
	"errors"
	"net"
)

var errStreamFD = errors.New("stream descriptor transfer unavailable")

type streamFDOffer struct{}
type streamFDReceive struct{}

func streamSocketPair() (*net.UnixConn, *net.UnixConn, error)           { return nil, nil, errStreamFD }
func offerStreamFD(*net.UnixConn) (*streamFDOffer, string, error)       { return nil, "", errStreamFD }
func receiveStreamFD(context.Context, string) (*streamFDReceive, error) { return nil, errStreamFD }
func (*streamFDOffer) Commit() error                                    { return errStreamFD }
func (*streamFDOffer) Close() error                                     { return nil }
func (*streamFDReceive) Conn() *net.UnixConn                            { return nil }
func (*streamFDReceive) AwaitCommit(context.Context) error              { return errStreamFD }
func (*streamFDReceive) Close() error                                   { return nil }
