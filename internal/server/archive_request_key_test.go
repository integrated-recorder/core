package server

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestArchiveRequestKeyRejectsAmbiguousStoredKeySelection(t *testing.T) {
	key := strings.Repeat("A", 43) + "="
	for _, raw := range []string{
		`null`, `""`, `"` + key + `","data_key":"` + key + `"`, `"` + key + `","DATA_KEY":null`,
		`"` + strings.Repeat("A", 42) + `B="`, `"` + strings.Repeat("A", 44) + `"`,
	} {
		var req archiveReplicaEncryptRequest
		if err := json.Unmarshal([]byte(`{"data_key":`+raw+`}`), &req); err == nil {
			t.Fatal("ambiguous or noncanonical archive key accepted")
		}
		clear(req.DataKey)
	}
	var req archiveReplicaRekeyRequest
	if err := json.Unmarshal([]byte(`{}`), &req); err != nil || req.DataKey != nil {
		t.Fatal("omitted key must select stored key")
	}
	if err := json.Unmarshal([]byte(`{"data_key":"`+key+`"}`), &req); err != nil || !bytes.Equal(req.DataKey, make([]byte, 32)) {
		t.Fatal("canonical key rejected")
	}
	clear(req.DataKey)
}
