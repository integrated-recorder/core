package storageprocess

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/integrated-recorder/core/internal/storageproto"
)

func TestNFSCapacityInputUsesOnlyPinnedConnection(t *testing.T) {
	for _, tc := range []struct {
		name, raw     string
		authenticated bool
	}{
		{"legacy", `{"server":"10.0.0.5","export":"/srv/archive"}`, false},
		{"v4 sys", `{"server":"10.0.0.5","export":"/export","directory":"ir","version":"4.2","security":"sys"}`, false},
		{"v4 private", `{"server":"nfs.lab.invalid","export":"/export","version":"4.0","security":"krb5p","kdc":"kdc.lab.invalid","username":"client@IR.TEST"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var want storageproto.Config
			if err := json.Unmarshal([]byte(tc.raw), &want.Values); err != nil {
				t.Fatal(err)
			}
			if tc.authenticated {
				want.Secrets = map[string]string{"password": "local-fixture"}
			}
			cfg := cloneConfig(want)
			cfg.Values["unrelated"] = json.RawMessage(`"must not cross"`)
			cfg.Secrets = map[string]string{"unrelated": "must not cross"}
			if tc.authenticated {
				cfg.Secrets["password"] = want.Secrets["password"]
			}
			r := &Runtime{config: cfg}
			raw, err := r.nfsCapacityInput()
			var got storageproto.Config
			if err != nil || json.Unmarshal(raw, &got) != nil || !reflect.DeepEqual(want, got) {
				t.Fatal("capacity probe lost the NFS protocol or included unrelated fields")
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := r.nfsCapacityInput(); err == nil {
				t.Fatal("credential available after close")
			}
		})
	}
}

func TestNFSCapacityRejectsChangedBinary(t *testing.T) {
	obj := objectStore{runtime: &Runtime{binary: "/verified/provider"}, nfsCapacityBinary: func() (string, error) { return "/new/provider", nil }}
	if _, err := obj.Capacity(context.Background()); !errors.Is(err, storageproto.ErrProtocol) {
		t.Fatal("unverified helper not blocked")
	}
	obj.nfsCapacityBinary = func() (string, error) { return "", errors.New("untrusted diagnostic") }
	if _, err := obj.Capacity(context.Background()); err != storageproto.ErrProtocol {
		t.Fatal("catalog error not sanitized")
	}
}
