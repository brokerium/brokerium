// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/agentseal"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

var discardLog = slog.New(slog.DiscardHandler)

func plain(name, content string) *agentv1.ManagedFile {
	return &agentv1.ManagedFile{Name: name, Content: &agentv1.ManagedFile_Plain{Plain: []byte(content)}}
}

func sealed(t *testing.T, pub []byte, node, name, content string) *agentv1.ManagedFile {
	t.Helper()
	box, err := agentseal.Seal(pub, node, []byte(content))
	if err != nil {
		t.Fatal(err)
	}
	return &agentv1.ManagedFile{Name: name, Content: &agentv1.ManagedFile_Sealed{Sealed: box}}
}

// newFilesAgent returns an enrolled agent of node n1 whose Kafka runs as a child process.
func newFilesAgent(t *testing.T) *Agent {
	t.Helper()
	dir := t.TempDir()
	a, err := New(Config{DataDir: filepath.Join(dir, "agent"), KafkaDir: filepath.Join(dir, "kafka"),
		KafkaDataDir: filepath.Join(dir, "data")}, discardLog)
	if err != nil {
		t.Fatal(err)
	}
	a.node = identity{NodeID: "n1", NodeName: "kafka-1"}
	return a
}

func TestWriteFiles(t *testing.T) {
	t.Parallel()
	a := newFilesAgent(t)
	k := a.kafka
	out, err := k.WriteFiles([]*agentv1.ManagedFile{
		plain("tls/ca.pem", "CA"),
		sealed(t, a.seal.PublicKey(), "n1", "tls/node.pem", "PRIVATE KEY"),
		plain("kafka_server_jaas.conf", "KafkaServer {};"),
	}, nil, a.openSealed)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "wrote 3 and removed 0") {
		t.Errorf("output %q", out)
	}
	for name, want := range map[string]string{"tls/ca.pem": "CA", "tls/node.pem": "PRIVATE KEY", "kafka_server_jaas.conf": "KafkaServer {};"} {
		path := filepath.Join(k.managedDir(), name)
		got, err := os.ReadFile(path)
		if err != nil || string(got) != want {
			t.Errorf("%s = %q (%v), want %q", name, got, err, want)
		}
		if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o640 {
			t.Errorf("%s has mode %v (%v), want 0640", name, info.Mode().Perm(), err)
		}
	}
	for _, dir := range []string{k.managedDir(), filepath.Join(k.managedDir(), "tls")} {
		if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o750 {
			t.Errorf("%s has mode %v (%v), want 0750", dir, info.Mode().Perm(), err)
		}
	}

	// Files are replaced and removed; missing files are skipped.
	out, err = k.WriteFiles([]*agentv1.ManagedFile{plain("tls/ca.pem", "CA 2")}, []string{"kafka_server_jaas.conf", "gone.conf"}, a.openSealed)
	if err != nil || !strings.Contains(out, "wrote 1 and removed 1") {
		t.Fatalf("WriteFiles = %q, %v", out, err)
	}
	if got, _ := os.ReadFile(filepath.Join(k.managedDir(), "tls/ca.pem")); string(got) != "CA 2" {
		t.Errorf("tls/ca.pem = %q after the replacement", got)
	}
	if _, err := os.Stat(filepath.Join(k.managedDir(), "kafka_server_jaas.conf")); !os.IsNotExist(err) {
		t.Errorf("the removed file is still there: %v", err)
	}
	entries, _ := os.ReadDir(filepath.Join(k.managedDir(), "tls"))
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") {
			t.Errorf("a temporary file stayed behind: %s", e.Name())
		}
	}
}

func TestWriteFilesRefusesBeforeWriting(t *testing.T) {
	t.Parallel()
	a := newFilesAgent(t)
	other, err := agentseal.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		files  []*agentv1.ManagedFile
		remove []string
		want   string
	}{
		{"a path out of the directory", []*agentv1.ManagedFile{plain("../node.json", "x")}, nil, "file name"},
		{"an absolute path", []*agentv1.ManagedFile{plain("/etc/passwd", "x")}, nil, "file name"},
		{"a hidden file", []*agentv1.ManagedFile{plain("tls/.key", "x")}, nil, "file name"},
		{"a removal out of the directory", nil, []string{"../seal.key"}, "file name"},
		{"the logging configuration of the agent", []*agentv1.ManagedFile{plain("log4j2.yaml", "x")}, nil, "writes itself"},
		{"no content", []*agentv1.ManagedFile{{Name: "x.conf"}}, nil, "no content"},
		{"a file that is too large", []*agentv1.ManagedFile{plain("big.bin", strings.Repeat("x", maxManagedFile+1))}, nil, "at most"},
		{"a payload sealed for another agent", []*agentv1.ManagedFile{sealed(t, other.PublicKey(), "n1", "node.pem", "KEY")}, nil, "not sealed for this agent"},
		{"a payload sealed for another node", []*agentv1.ManagedFile{sealed(t, a.seal.PublicKey(), "n2", "node.pem", "KEY")}, nil, "not sealed for this agent"},
	}
	for _, tt := range tests {
		// The first file is valid, so a refusal must come before anything is written.
		files := append([]*agentv1.ManagedFile{plain("first.conf", "first")}, tt.files...)
		_, err := a.kafka.WriteFiles(files, tt.remove, a.openSealed)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: WriteFiles = %v, want %q", tt.name, err, tt.want)
		}
		if _, err := os.Stat(filepath.Join(a.kafka.managedDir(), "first.conf")); !os.IsNotExist(err) {
			t.Errorf("%s: the valid file was written before the refusal (%v)", tt.name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(a.kafka.managedDir()), "seal.key")); err != nil {
		t.Errorf("the seal key is gone: %v", err)
	}
}

func TestSealKeyStaysAcrossRestarts(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := Config{DataDir: filepath.Join(dir, "agent"), KafkaDir: filepath.Join(dir, "kafka"), KafkaDataDir: filepath.Join(dir, "data")}
	first, err := New(cfg, discardLog)
	if err != nil {
		t.Fatal(err)
	}
	path := first.path(sealKeyFile)
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("seal key mode %v (%v), want 0600", info.Mode().Perm(), err)
	}
	// Enrolling again replaces the credentials, not the seal key.
	if err := first.removeFiles(credentialsFile, legacyCertFile, legacyKeyFile, secretFile); err != nil {
		t.Fatal(err)
	}
	second, err := New(cfg, discardLog)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.seal.PublicKey(), second.seal.PublicKey()) {
		t.Error("the seal key changed after a restart")
	}
	if err := os.WriteFile(path, []byte("damaged"), 0o600); err != nil {
		t.Fatal(err)
	}
	third, err := New(cfg, discardLog)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(third.seal.PublicKey(), second.seal.PublicKey()) || len(third.seal.PublicKey()) != agentseal.KeySize {
		t.Error("a damaged seal key was not replaced")
	}
}
