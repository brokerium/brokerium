// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agentseal

import (
	"bytes"
	"testing"
)

func TestSealAndOpen(t *testing.T) {
	t.Parallel()
	key, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	secret := []byte("KafkaServer { org.apache.kafka.common.security.plain.PlainLoginModule required; };")
	sealed, err := Seal(key.PublicKey(), "n1", secret)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sealed, secret[:16]) {
		t.Fatal("the sealed payload contains the plaintext")
	}
	again, err := Seal(key.PublicKey(), "n1", secret)
	if err != nil || bytes.Equal(again, sealed) {
		t.Errorf("sealing the same payload twice gave the same ciphertext (%v)", err)
	}
	plain, err := key.Open("n1", sealed)
	if err != nil || !bytes.Equal(plain, secret) {
		t.Fatalf("Open = %q, %v", plain, err)
	}

	// The key survives a restart of the agent.
	stored, err := ParseKey(key.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored.PublicKey(), key.PublicKey()) {
		t.Fatal("the parsed key has another public key")
	}
	if plain, err := stored.Open("n1", sealed); err != nil || !bytes.Equal(plain, secret) {
		t.Errorf("Open with the stored key = %q, %v", plain, err)
	}
}

func TestPayloadsForOtherNodesDoNotOpen(t *testing.T) {
	t.Parallel()
	mine, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	other, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	forOther, err := Seal(other.PublicKey(), "n2", []byte("secret of n2"))
	if err != nil {
		t.Fatal(err)
	}
	forMe, err := Seal(mine.PublicKey(), "n1", []byte("secret of n1"))
	if err != nil {
		t.Fatal(err)
	}
	tampered := bytes.Clone(forMe)
	tampered[len(tampered)-1] ^= 1
	tests := []struct {
		name   string
		key    *Key
		node   string
		sealed []byte
	}{
		{"the key of another node", mine, "n1", forOther},
		{"the key of another node and its id", mine, "n2", forOther},
		// A host cloned with the state directory of another agent has its key, but not its node id.
		{"a copy of the key under another node id", mine, "n2", forMe},
		{"a changed ciphertext", mine, "n1", tampered},
		{"a truncated ciphertext", mine, "n1", forMe[:20]},
		{"no ciphertext", mine, "n1", nil},
	}
	for _, tt := range tests {
		if plain, err := tt.key.Open(tt.node, tt.sealed); err == nil {
			t.Errorf("%s: opened %q", tt.name, plain)
		}
	}
}

func TestSealRejectsBadKeys(t *testing.T) {
	t.Parallel()
	for name, pub := range map[string][]byte{"empty": nil, "short": make([]byte, 31), "long": make([]byte, 33)} {
		if _, err := Seal(pub, "n1", []byte("x")); err == nil {
			t.Errorf("%s key accepted", name)
		}
	}
	if _, err := ParseKey(make([]byte, 16)); err == nil {
		t.Error("a 16-byte private key was accepted")
	}
}
