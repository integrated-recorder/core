package tlsserver

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestProbeTrustOnlyExportsConfiguredPublicLeaf(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "security", "https.json")
	if err := os.Mkdir(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	hosts := []string{"127.0.0.1", "::1", "example.test"}
	cert, key, err := generateCertificate(hosts)
	if err != nil {
		t.Fatal(err)
	}
	saved := state{Version: 1, Enabled: true, Redirect: true, Port: 8443, Hosts: hosts, SelfSigned: true, Certificate: cert + key, PrivateKey: key}
	write := func() {
		t.Helper()
		data, err := json.Marshal(saved)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write()
	for _, host := range hosts {
		out, err := ProbeTrust(root, host)
		if err != nil || string(out) != cert {
			t.Fatal("expected only re-encoded public leaf")
		}
	}
	deny := func(host string) {
		t.Helper()
		if out, err := ProbeTrust(root, host); err == nil || len(out) != 0 {
			t.Fatal("invalid probe exported trust")
		}
	}
	deny("other.test")
	saved.Enabled = false
	write()
	deny(hosts[0])
	saved.Enabled = true
	saved.Redirect = false
	write()
	deny(hosts[0])
	saved.Redirect = true
	saved.PrivateKey = "invalid"
	write()
	deny(hosts[0])
	saved.ACME = true
	saved.SelfSigned = false
	saved.Certificate = ""
	saved.PrivateKey = ""
	saved.Hosts = []string{"example.test"}
	write()
	if out, err := ProbeTrust(root, "example.test"); err != nil || string(out) != "system-roots\n" {
		t.Fatal("ACME must use system PKI")
	}
	deny("127.0.0.1")
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	deny("example.test")
}
