// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

// Package agentseal encrypts payloads for one agent (ADR 0027). Every agent keeps an X25519 key
// pair in its state directory and announces the public key in its hello; the server seals secrets
// for that key with HPKE (RFC 9180) in base mode with DHKEM(X25519, HKDF-SHA256), HKDF-SHA256 and
// AES-256-GCM, and only the agent opens them, whatever the agent transport is. The HPKE info names
// the purpose and the node, so a payload sealed for one node does not open on another node, not
// even on one that holds a copy of the key.
package agentseal

import (
	"crypto/ecdh"
	"crypto/hpke"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
)

// KeySize is the size of the public and private keys.
const KeySize = 32

// domain starts the HPKE info of every payload.
const domain = "brokerium-sealed-v1"

// info is the domain and the node id, each as a 4-byte big-endian length followed by its bytes.
func info(nodeID string) []byte {
	b := make([]byte, 0, 8+len(domain)+len(nodeID))
	for _, f := range []string{domain, nodeID} {
		b = binary.BigEndian.AppendUint32(b, uint32(len(f))) //nolint:gosec // node ids are short
		b = append(b, f...)
	}
	return b
}

var (
	kem  = hpke.DHKEM(ecdh.X25519())
	kdf  = hpke.HKDFSHA256()
	aead = hpke.AES256GCM()
)

// Key is the key pair of an agent.
type Key struct {
	priv *ecdh.PrivateKey
}

// GenerateKey creates a key pair.
func GenerateKey() (*Key, error) {
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	return &Key{priv: priv}, nil
}

// ParseKey reads a private key written by Bytes.
func ParseKey(raw []byte) (*Key, error) {
	priv, err := ecdh.X25519().NewPrivateKey(raw)
	if err != nil {
		return nil, fmt.Errorf("seal key: %w", err)
	}
	return &Key{priv: priv}, nil
}

// Bytes is the private key.
func (k *Key) Bytes() []byte { return k.priv.Bytes() }

// PublicKey is the public key the agent announces.
func (k *Key) PublicKey() []byte { return k.priv.PublicKey().Bytes() }

// Open decrypts a payload sealed for this key and node.
func (k *Key) Open(nodeID string, sealed []byte) ([]byte, error) {
	priv, err := hpke.NewDHKEMPrivateKey(k.priv)
	if err != nil {
		return nil, err
	}
	plain, err := hpke.Open(priv, kdf, aead, info(nodeID), sealed)
	if err != nil {
		return nil, errors.New("the payload is not sealed for this agent and node")
	}
	return plain, nil
}

// Seal encrypts plaintext for the agent of node nodeID with the public key it announced.
func Seal(publicKey []byte, nodeID string, plaintext []byte) ([]byte, error) {
	if len(publicKey) != KeySize {
		return nil, fmt.Errorf("seal key of the agent: %d bytes, want %d", len(publicKey), KeySize)
	}
	pub, err := kem.NewPublicKey(publicKey)
	if err != nil {
		return nil, fmt.Errorf("seal key of the agent: %w", err)
	}
	return hpke.Seal(pub, kdf, aead, info(nodeID), plaintext)
}
