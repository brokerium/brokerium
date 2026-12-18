// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"errors"
	"fmt"
	"io/fs"
	"os"

	"google.golang.org/protobuf/proto"

	"github.com/brokerium/brokerium/internal/agentseal"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// sealKeyFile holds the X25519 private key that the server seals payloads for (ADR 0027). It
// stays across restarts and enrollments; uninstalling the agent removes it with the state.
const sealKeyFile = "seal.key"

// loadSealKey reads the seal key or creates it once. A damaged key is replaced: payloads sealed
// for it cannot be opened anyway, and the next hello announces the new public key.
func (a *Agent) loadSealKey() error {
	raw, err := os.ReadFile(a.path(sealKeyFile))
	switch {
	case err == nil:
		key, perr := agentseal.ParseKey(raw)
		if perr == nil {
			a.seal = key
			return nil
		}
		a.log.Warn("replacing the damaged seal key", "file", a.path(sealKeyFile), "error", perr)
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("reading the seal key: %w", err)
	}
	key, err := agentseal.GenerateKey()
	if err != nil {
		return err
	}
	if err := writeFileAtomic(a.path(sealKeyFile), key.Bytes(), 0o600); err != nil {
		return fmt.Errorf("storing the seal key: %w", err)
	}
	a.seal = key
	return nil
}

// openSealed decrypts a payload the server sealed for this agent and its node.
func (a *Agent) openSealed(sealed []byte) ([]byte, error) {
	if a.node.NodeID == "" {
		return nil, errors.New("the agent is not enrolled")
	}
	return a.seal.Open(a.node.NodeID, sealed)
}

// openMessage decrypts a sealed protobuf message into m; empty payloads leave m empty.
func (a *Agent) openMessage(sealed []byte, m proto.Message, what string) error {
	if len(sealed) == 0 {
		return nil
	}
	plain, err := a.openSealed(sealed)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	if err := proto.Unmarshal(plain, m); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}

// secretProperties opens the sealed properties of WriteConfig.
func (a *Agent) secretProperties(sealed []byte) (map[string]string, error) {
	var p agentv1.SecretProperties
	err := a.openMessage(sealed, &p, "sealed properties")
	return p.GetProperties(), err
}

// scramCredentials opens the sealed SCRAM credentials of FormatStorage.
func (a *Agent) scramCredentials(sealed []byte) ([]*agentv1.ScramCredential, error) {
	var c agentv1.ScramCredentials
	err := a.openMessage(sealed, &c, "sealed SCRAM credentials")
	return c.GetCredentials(), err
}
