// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/brokerium/brokerium/internal/agentseal"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

func TestParseProperties(t *testing.T) {
	t.Parallel()
	got := parseProperties("# comment\n! comment\n\nnode.id=1\nlog.dirs : /data/a,\\\n    /data/b\n" +
		"listeners PLAINTEXT://:9092\r\nempty=\nescaped\\=key=a\\\\b\\tc\\u0041\n  indented = value  \nlast=x\\\n")
	want := map[string]string{"node.id": "1", "log.dirs": "/data/a,/data/b", "listeners": "PLAINTEXT://:9092", "empty": "",
		"escaped=key": "a\\b\tcA", "indented": "value", "last": "x"}
	if !maps.Equal(got, want) {
		t.Errorf("parseProperties = %q, want %q", got, want)
	}
}

func TestEscapePropertyReadsBack(t *testing.T) {
	t.Parallel()
	for _, v := range []string{`RULE:^CN=(.*?)\.example$/$1/`, " leading", `C:\kafka`, "plain"} {
		if got := parseProperties("k=" + escapeProperty(v) + "\n")["k"]; got != v {
			t.Errorf("%q reads back as %q", v, got)
		}
	}
}

func TestJvmOptions(t *testing.T) {
	t.Parallel()
	args := []string{"/usr/lib/jvm/java-17/bin/java", "-Xmx2G", "-Xms2G", "-server", "-XX:+UseG1GC", "-XX:MaxGCPauseMillis=20",
		"-Xlog:gc*:file=/var/log/kafka/gc.log", "-Dcom.sun.management.jmxremote", "-Dkafka.logs.dir=/var/log/kafka",
		"-Dlog4j.configuration=file:/opt/kafka/config/log4j.properties", "-cp", "/opt/kafka/libs/kafka-clients-3.9.1.jar",
		"-javaagent:/opt/jmx/jmx_prometheus_javaagent-0.20.0.jar=7071:/etc/kafka/jmx.yml", "-Djavax.net.ssl.keyStorePassword=hunter2",
		"-Djava.net.preferIPv4Stack=true", "kafka.Kafka", "/etc/kafka/server.properties"}
	o := jvmOptions(args)
	switch {
	case o.GetJava() != "/usr/lib/jvm/java-17/bin/java", o.GetHeapOpts() != "-Xmx2G -Xms2G":
		t.Errorf("java %q, heap %q", o.GetJava(), o.GetHeapOpts())
	case o.GetPerformanceOpts() != "-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20":
		t.Errorf("performance options %q", o.GetPerformanceOpts())
	case len(o.GetOther()) != 4:
		t.Errorf("other options %q", o.GetOther())
	case o.GetKafkaOpts() != "-javaagent:/opt/jmx/jmx_prometheus_javaagent-0.20.0.jar=7071:/etc/kafka/jmx.yml "+
		"-Djavax.net.ssl.keyStorePassword=(secret) -Djava.net.preferIPv4Stack=true":
		t.Errorf("KAFKA_OPTS %q", o.GetKafkaOpts())
	case !slices.Equal(o.GetJavaAgents(), []string{"-javaagent:/opt/jmx/jmx_prometheus_javaagent-0.20.0.jar=7071:/etc/kafka/jmx.yml"}):
		t.Errorf("java agents %q", o.GetJavaAgents())
	case o.GetFromEnvironment():
		t.Error("options of the command line are not from the environment")
	}
	environOptions(o, "PATH=/usr/bin\x00KAFKA_HEAP_OPTS=-Xmx3g\x00KAFKA_OPTS=-Dssl.password=x -javaagent:/a.jar=1:/b\x00")
	if o.GetHeapOpts() != "-Xmx3g" || o.GetKafkaOpts() != "-Dssl.password=(secret) -javaagent:/a.jar=1:/b" || !o.GetFromEnvironment() ||
		!slices.Equal(o.GetJavaAgents(), []string{"-javaagent:/a.jar=1:/b"}) {
		t.Errorf("options of the environment: %v", o)
	}
}

func TestParseUnit(t *testing.T) {
	t.Parallel()
	u := parseUnit("ExecStart={ path=/opt/kafka/bin/kafka-server-start.sh ; argv[]=/opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties ; " +
		"ignore_errors=no ; start_time=[n/a] ; pid=0 ; code=(null) ; status=0/0 }\nUser=kafka\n" +
		"Environment=\"KAFKA_HEAP_OPTS=-Xmx1G -Xms1G\" KAFKA_SSL_PASSWORD=hunter2 LOG_DIR=/var/log/kafka\n" +
		"EnvironmentFiles=/etc/default/kafka (ignore_errors=yes)\nFragmentPath=/etc/systemd/system/kafka.service\n" +
		"ActiveState=active\nUnitFileState=enabled\nMainPID=4242\n")
	switch {
	case u.GetExecStart() != "/opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties", u.GetUser() != "kafka":
		t.Errorf("ExecStart %q, User %q", u.GetExecStart(), u.GetUser())
	case !slices.Equal(u.GetEnvironment(), []string{"KAFKA_HEAP_OPTS=-Xmx1G -Xms1G", "KAFKA_SSL_PASSWORD=(secret)", "LOG_DIR=/var/log/kafka"}):
		t.Errorf("Environment %q", u.GetEnvironment())
	case !slices.Equal(u.GetEnvironmentFiles(), []string{"/etc/default/kafka"}), u.GetFragmentPath() != "/etc/systemd/system/kafka.service":
		t.Errorf("EnvironmentFiles %q, FragmentPath %q", u.GetEnvironmentFiles(), u.GetFragmentPath())
	case u.GetActiveState() != "active" || u.GetUnitFileState() != "enabled" || u.GetMainPid() != 4242:
		t.Errorf("states %q %q, pid %d", u.GetActiveState(), u.GetUnitFileState(), u.GetMainPid())
	}
}

// kafkaRelease creates a Kafka installation of version in dir.
func kafkaRelease(t *testing.T, dir, version string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "libs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "libs", "kafka-clients-"+version+".jar"), []byte("jar"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// newAdoptedKafka returns a Kafka adopted with the operator's server.properties and installation of
// Kafka 3.9.1, which kafka.service runs as process 4242.
func newAdoptedKafka(t *testing.T) (*Kafka, *commands, string) {
	t.Helper()
	operator := t.TempDir()
	home := kafkaRelease(t, filepath.Join(operator, "kafka"), "3.9.1")
	config := filepath.Join(operator, "server.properties")
	if err := os.WriteFile(config, []byte("process.roles=broker\nnode.id=101\nlog.dirs=/data/k1,/data/k2\n"+
		"listeners=PLAINTEXT://:9092\npassword.encoder.secret=s3cret\nsasl.jaas.config=x required;\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	cfg := Config{DataDir: t.TempDir(), KafkaDir: t.TempDir(), Process: "systemd", KafkaConfig: config, Preinstalled: home,
		TakeoverUnit: "kafka.service"}
	k := newKafka(cfg)
	cmds := &commands{}
	k.run, k.systemctl, k.unitFile = cmds.run, "/usr/bin/systemctl", filepath.Join(t.TempDir(), kafkaUnit)
	k.javaAt = time.Now().Add(time.Hour)
	proc := newFakeProc(1_700_000_000)
	proc.add(4242, 1, 500, "0", "/usr/bin/java", "-Xmx2G", "-Xms2G", "-cp", jars(filepath.Join(home, "libs"), "kafka-clients-3.9.1.jar"),
		"-javaagent:/opt/jmx/jmx_prometheus_javaagent-0.20.0.jar=7071:/etc/kafka/jmx.yml", "kafka.Kafka", config, "--override", "broker.rack=r1")
	k.proc = proc.fs
	units := autostart(false)
	cmds.reply = func(name string, args []string) ([]byte, error) {
		if len(args) > 1 && args[0] == "show" && args[1] == "kafka.service" {
			return []byte("ExecStart={ path=" + home + "/bin/kafka-server-start.sh ; argv[]=" + home + "/bin/kafka-server-start.sh " + config +
				" ; ignore_errors=no }\nUser=kafka\nFragmentPath=/etc/systemd/system/kafka.service\nActiveState=active\nMainPID=4242\n"), nil
		}
		return units(name, args)
	}
	return k, cmds, home
}

func TestInspectSealsTheSecrets(t *testing.T) {
	t.Parallel()
	k, _, home := newAdoptedKafka(t)
	server, err := agentseal.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	in, err := k.Inspect(context.Background(), &agentv1.InspectKafka{SealPublicKey: server.PublicKey()}, "node-1")
	if err != nil {
		t.Fatal(err)
	}
	switch {
	case in.GetConfigPath() != k.cfg.KafkaConfig || len(in.GetConfigSha256()) != 64:
		t.Errorf("config %q, sha256 %q", in.GetConfigPath(), in.GetConfigSha256())
	case !maps.Equal(in.GetProperties(), map[string]string{"process.roles": "broker", "node.id": "101", "log.dirs": "/data/k1,/data/k2",
		"listeners": "PLAINTEXT://:9092", "broker.rack": "r1"}):
		t.Errorf("properties %q", in.GetProperties())
	case !slices.Equal(in.GetSecretKeys(), []string{"password.encoder.secret", "sasl.jaas.config"}):
		t.Errorf("secret keys %q", in.GetSecretKeys())
	case in.GetUnit().GetName() != "kafka.service" || in.GetUnit().GetMainPid() != 4242 || in.GetProcess().GetPid() != 4242 || in.GetAgentUnit():
		t.Errorf("unit %v, process %v, agent unit %v", in.GetUnit(), in.GetProcess(), in.GetAgentUnit())
	case in.GetKafkaVersion() != "3.9.1" || in.GetKafkaHome() != home || in.GetTakeoverUnit() != "kafka.service" || in.GetKafkaUser() == "":
		t.Errorf("version %q, home %q, takeover unit %q, user %q", in.GetKafkaVersion(), in.GetKafkaHome(), in.GetTakeoverUnit(), in.GetKafkaUser())
	case !slices.Equal(in.GetDataDirs(), []string{"/data/k1", "/data/k2"}) || in.GetJvm().GetHeapOpts() != "-Xmx2G -Xms2G" ||
		len(in.GetJvm().GetJavaAgents()) != 1:
		t.Errorf("data dirs %q, jvm %v", in.GetDataDirs(), in.GetJvm())
	}
	plain, err := server.Open("node-1", in.GetSealedSecretProperties())
	if err != nil {
		t.Fatal(err)
	}
	var secret agentv1.SecretProperties
	if err := proto.Unmarshal(plain, &secret); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(secret.GetProperties(), map[string]string{"password.encoder.secret": "s3cret", "sasl.jaas.config": "x required;"}) {
		t.Errorf("sealed secrets %q", secret.GetProperties())
	}
	if _, err := server.Open("node-2", in.GetSealedSecretProperties()); err == nil {
		t.Error("the secrets open for another node")
	}
	without, err := k.Inspect(context.Background(), &agentv1.InspectKafka{}, "node-1")
	if err != nil || len(without.GetSealedSecretProperties()) != 0 || len(without.GetSecretKeys()) != 2 {
		t.Errorf("without a key: sealed %d bytes, keys %q (%v)", len(without.GetSealedSecretProperties()), without.GetSecretKeys(), err)
	}
	for _, c := range []*agentv1.InspectKafka{{SealPublicKey: []byte("short")}, {Unit: "brokerium-kafka.service"}, {ConfigPath: "server.properties"}} {
		if _, err := k.Inspect(context.Background(), c, "node-1"); err == nil {
			t.Errorf("Inspect(%v) succeeds", c)
		}
	}
}

func TestSwitchUnitAndRollback(t *testing.T) {
	t.Parallel()
	k, cmds, home := newAdoptedKafka(t)
	own := kafkaRelease(t, filepath.Join(k.cfg.KafkaDir, "3.9.1"), "3.9.1")
	if out, err := k.Install(context.Background(), "3.9.1", "", true); err != nil || !strings.Contains(out, own) {
		t.Fatalf("Install own = %q, %v", out, err)
	}
	if err := k.SwitchUnit(&agentv1.SwitchUnit{Unit: "kafka.service", Version: "3.9.1"}); err == nil {
		t.Fatal("switched without the configuration for brokerium-kafka.service")
	}
	if err := k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "101"}}, nil); !errors.Is(err, errAdopted) {
		t.Fatalf("WriteConfig without takeover: %v", err)
	}
	if err := k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "101"}, Takeover: true}, nil); err != nil {
		t.Fatal(err)
	}
	if raw, _ := os.ReadFile(k.cfg.KafkaConfig); !strings.Contains(string(raw), "password.encoder.secret") {
		t.Fatal("WriteConfig with takeover changed the operator's server.properties")
	}
	cmds.take()
	if err := k.SwitchUnit(&agentv1.SwitchUnit{Unit: "kafka.service", Version: "3.9.1"}); err != nil {
		t.Fatal(err)
	}
	if got := cmds.take(); !slices.Equal(got[:2], []string{"sudo -n /usr/bin/systemctl stop kafka.service", "sudo -n /usr/bin/systemctl disable kafka.service"}) ||
		!slices.Contains(got, sudo("start")) || !slices.Contains(got, sudo("enable")) {
		t.Errorf("switch runs %q", got)
	}
	switch target, _ := os.Readlink(k.currentLink()); {
	case k.Adopted() || k.configPath() != k.ownConfigPath():
		t.Errorf("after the switch: adopted %v, configuration %s", k.Adopted(), k.configPath())
	case target != own || !slices.Equal(k.dataDirs(), []string{"/data/k1", "/data/k2"}):
		t.Errorf("current %q, data dirs %q", target, k.dataDirs())
	}
	if env, _ := os.ReadFile(k.kafkaEnvPath()); !strings.Contains(string(env), "BROKERIUM_KAFKA_CONFIG="+k.ownConfigPath()+"\n") {
		t.Errorf("kafka.env %q", env)
	}
	again := newKafka(k.cfg)
	if again.Adopted() || again.state.Installed["3.9.1"] != own || !slices.Equal(again.dataDirs(), []string{"/data/k1", "/data/k2"}) {
		t.Errorf("after a restart of the agent: adopted %v, release %q, data dirs %q", again.Adopted(), again.state.Installed["3.9.1"], again.dataDirs())
	}
	if err := k.SwitchUnit(&agentv1.SwitchUnit{Unit: "kafka.service", Rollback: true}); err != nil {
		t.Fatal(err)
	}
	if got := cmds.take(); !slices.Contains(got, sudo("stop")) || !slices.Contains(got, sudo("disable")) ||
		!slices.Equal(got[len(got)-2:], []string{"sudo -n /usr/bin/systemctl enable kafka.service", "sudo -n /usr/bin/systemctl start kafka.service"}) {
		t.Errorf("rollback runs %q", got)
	}
	if !k.Adopted() || k.configPath() != k.cfg.KafkaConfig || k.state.Installed["3.9.1"] != home || k.state.HeapOpts != "" {
		t.Errorf("after the rollback: adopted %v, configuration %s, release %q", k.Adopted(), k.configPath(), k.state.Installed["3.9.1"])
	}
}

func TestSwitchUnitRefuses(t *testing.T) {
	t.Parallel()
	k, _, _ := newAdoptedKafka(t)
	if err := k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "101"}, Takeover: true}, nil); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		c    *agentv1.SwitchUnit
		want string
	}{
		{"another unit", &agentv1.SwitchUnit{Unit: "confluent-kafka.service", Version: "3.9.1"}, "BROKERIUM_AGENT_TAKEOVER_UNIT=confluent-kafka.service"},
		{"release of the operator only", &agentv1.SwitchUnit{Unit: "kafka.service", Version: "3.9.1"}, "is not installed in"},
		{"bad version", &agentv1.SwitchUnit{Unit: "kafka.service", Version: "../x"}, "is not installed"},
	}
	for _, tt := range tests {
		if err := k.SwitchUnit(tt.c); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v, want %q", tt.name, err, tt.want)
		}
	}
	managed, _ := newUnitKafka(t, false)
	if err := managed.SwitchUnit(&agentv1.SwitchUnit{Version: "4.3.1"}); !errors.Is(err, errNotAdopted) {
		t.Errorf("a node that was not adopted: %v", err)
	}
	if err := managed.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "1"}, Takeover: true}, nil); !errors.Is(err, errNotAdopted) {
		t.Errorf("WriteConfig with takeover on a node that was not adopted: %v", err)
	}
}

func TestInstallOwnDirectory(t *testing.T) {
	t.Parallel()
	k, _, home := newAdoptedKafka(t)
	if out, err := k.Install(context.Background(), "3.9.1", "", false); err != nil || out != "already installed at "+home {
		t.Errorf("Install = %q, %v; the operator's release counts without own_directory", out, err)
	}
	k.cfg.Preinstalled = filepath.Join(k.cfg.KafkaDir, "3.9.1")
	if _, err := k.Install(context.Background(), "3.9.1", "", true); err == nil || !strings.Contains(err.Error(), "BROKERIUM_AGENT_KAFKA_DIR") {
		t.Errorf("own installation over the operator's: %v", err)
	}
}
