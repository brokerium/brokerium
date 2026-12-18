// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/brokerium/brokerium/internal/agentseal"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

func TestWriteConfigWithSecrets(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	k := newKafka(Config{DataDir: dir, KafkaDir: dir, KafkaDataDir: dir})
	const jaas = "listener.name.client.plain.sasl.jaas.config"
	secret := map[string]string{jaas: `org.apache.kafka.common.security.plain.PlainLoginModule required user_alice="s3cr3t-pass";`}
	mode := func() os.FileMode {
		t.Helper()
		info, err := os.Stat(k.configPath())
		if err != nil {
			t.Fatal(err)
		}
		return info.Mode().Perm()
	}

	if err := k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "1"}}, nil); err != nil {
		t.Fatal(err)
	}
	if got := mode(); got != 0o644 {
		t.Errorf("server.properties without secrets has mode %v, want 0644", got)
	}
	if err := k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "1"}}, secret); err != nil {
		t.Fatal(err)
	}
	if got := mode(); got != 0o640 {
		t.Errorf("server.properties with secrets has mode %v, want 0640", got)
	}
	raw, err := os.ReadFile(k.configPath())
	if err != nil {
		t.Fatal(err)
	}
	if want := jaas + "=" + secret[jaas] + "\nnode.id=1\n"; !strings.HasSuffix(string(raw), want) {
		t.Errorf("server.properties = %q, want it to end with %q", raw, want)
	}
	if files, _ := filepath.Glob(filepath.Join(dir, ".server.properties*")); len(files) != 0 {
		t.Errorf("temporary files left behind: %v", files)
	}

	refused := map[string]map[string]string{
		"a key that is plain and sealed": {"node.id": "2"},
		"a line break in a sealed value": {jaas: "x\nprocess.roles=controller"},
	}
	for name, s := range refused {
		if err := k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "1"}}, s); err == nil {
			t.Errorf("%s: WriteConfig accepted it", name)
		}
	}
	if after, _ := os.ReadFile(k.configPath()); string(after) != string(raw) {
		t.Errorf("a refused configuration changed server.properties to %q", after)
	}
}

func TestFormatWithScramCredentials(t *testing.T) {
	t.Parallel()
	k, cmds := newUnitKafka(t, true)
	const password = "Wk9q-x1_a7Rr8bZ2"
	var args string
	cmds.reply = func(name string, a []string) ([]byte, error) {
		if !strings.HasSuffix(name, "kafka-storage.sh") {
			return nil, nil
		}
		if len(a) != 1 || !strings.HasPrefix(a[0], "@") {
			t.Errorf("kafka-storage.sh got %q, want one argument file", a)
			return nil, nil
		}
		info, err := os.Stat(a[0][1:])
		if err != nil {
			return nil, err
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("the argument file has mode %v, want 0600", info.Mode().Perm())
		}
		raw, err := os.ReadFile(a[0][1:])
		args = string(raw)
		return []byte("Bootstrap metadata: BootstrapMetadata(records=[UserScramCredentialRecord(name='brokerium-admin', salt=[1])])\n" +
			"Formatting dynamic metadata voter directory /var/lib/kafka/data"), err
	}
	scram := []*agentv1.ScramCredential{{Mechanism: "SCRAM-SHA-512", Name: "brokerium-admin", Password: password}}
	out, err := k.Format(context.Background(), "-T24WIV1qAW8jTuuHea1pw", agentv1.FormatMode_FORMAT_MODE_STANDALONE, "", scram)
	if err != nil {
		t.Fatal(err)
	}
	want := "format\n--cluster-id=-T24WIV1qAW8jTuuHea1pw\n--config\n" + k.configPath() + "\n--ignore-formatted\n--standalone\n" +
		"--add-scram\nSCRAM-SHA-512=[name=brokerium-admin,password=" + password + "]\n"
	if args != want {
		t.Errorf("argument file %q, want %q", args, want)
	}
	for _, call := range cmds.take() {
		if strings.Contains(call, password) {
			t.Errorf("the password is on the command line %q", call)
		}
	}
	if strings.Contains(out, "UserScramCredentialRecord") || !strings.Contains(out, "SCRAM credentials (not shown)") ||
		!strings.Contains(out, "Formatting dynamic metadata voter directory") {
		t.Errorf("Format output %q", out)
	}
	if files, _ := filepath.Glob(filepath.Join(k.cfg.DataDir, ".format-*")); len(files) != 0 {
		t.Errorf("argument files left behind: %v", files)
	}

	for name, c := range map[string]*agentv1.ScramCredential{
		"an unknown mechanism":       {Mechanism: "SCRAM-SHA-1", Name: "alice", Password: password},
		"a comma in the password":    {Mechanism: "SCRAM-SHA-256", Name: "alice", Password: "abc,defgh"},
		"an equals sign in the name": {Mechanism: "SCRAM-SHA-256", Name: "a=b", Password: password},
	} {
		if _, err := k.Format(context.Background(), "id", agentv1.FormatMode_FORMAT_MODE_JOIN, "", []*agentv1.ScramCredential{c}); err == nil {
			t.Errorf("%s: Format accepted it", name)
		}
	}
	if calls := cmds.take(); len(calls) != 0 {
		t.Errorf("refused credentials ran %q", calls)
	}
}

func TestSealedPayloadsOfCommands(t *testing.T) {
	t.Parallel()
	key, err := agentseal.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	a := &Agent{seal: key}
	a.node.NodeID = "n1"
	seal := func(m proto.Message, node string) []byte {
		raw, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		sealed, err := agentseal.Seal(key.PublicKey(), node, raw)
		if err != nil {
			t.Fatal(err)
		}
		return sealed
	}
	props, err := a.secretProperties(seal(&agentv1.SecretProperties{Properties: map[string]string{"k": "v"}}, "n1"))
	if err != nil || props["k"] != "v" {
		t.Errorf("secretProperties = %v, %v", props, err)
	}
	creds, err := a.scramCredentials(seal(&agentv1.ScramCredentials{Credentials: []*agentv1.ScramCredential{{Name: "alice"}}}, "n1"))
	if err != nil || len(creds) != 1 || creds[0].GetName() != "alice" {
		t.Errorf("scramCredentials = %v, %v", creds, err)
	}
	if props, err := a.secretProperties(nil); err != nil || props != nil {
		t.Errorf("no sealed properties: %v, %v", props, err)
	}
	if _, err := a.secretProperties(seal(&agentv1.SecretProperties{}, "n2")); err == nil {
		t.Error("properties sealed for another node opened")
	}
}

func TestBindableAddresses(t *testing.T) {
	t.Parallel()
	ipnet := func(s string) net.Addr { return &net.IPNet{IP: net.ParseIP(s), Mask: net.CIDRMask(24, 32)} }
	addrs := []net.Addr{ipnet("10.0.0.7"), ipnet("127.0.0.1"), ipnet("fe80::1"), ipnet("2001:db8::7"), ipnet("192.168.1.20"),
		ipnet("10.0.0.7"), &net.IPAddr{IP: net.ParseIP("172.18.0.3")}, ipnet("0.0.0.0"), ipnet("ff02::1")}
	want := []string{"10.0.0.7", "172.18.0.3", "192.168.1.20", "2001:db8::7"}
	if got := bindable(addrs); !slices.Equal(got, want) {
		t.Errorf("bindable = %v, want %v", got, want)
	}
}
