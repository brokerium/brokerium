// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package api

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/agentcfg"
)

// installTools stand in for the tools the install script runs as root: the accounts exist, sudo
// and visudo accept the rule, and curl downloads a binary. systemctl, chown, runuser and install
// append their calls to $FAKE/calls; install -d creates directories below $FAKE.
var installTools = map[string]string{
	"id":        `if [ "$1" = -u ]; then echo 0; fi`,
	"getent":    `exit 0`,
	"groupadd":  `echo "groupadd $*" >> "$FAKE/calls"`,
	"useradd":   `echo "useradd $*" >> "$FAKE/calls"`,
	"usermod":   `echo "usermod $*" >> "$FAKE/calls"`,
	"visudo":    `exit 0`,
	"sudo":      `exit 0`,
	"systemctl": `echo "systemctl $*" >> "$FAKE/calls"`,
	"runuser":   `echo "runuser $*" >> "$FAKE/calls"`,
	"chown":     `echo "chown $*" >> "$FAKE/calls"`,
	"install": `echo "install $*" >> "$FAKE/calls"
for last; do :; done
case "$last" in "$FAKE"/*) mkdir -p "$last" ;; esac`,
	"curl": `while [ $# -gt 1 ]; do
  if [ "$1" = -o ]; then echo agent > "$2"; exit 0; fi
  shift
done`,
}

// installHost is a host below a directory that the install script sets up.
type installHost struct {
	base   string
	layout scriptLayout
	shell  string
}

func newInstallHost(t *testing.T, shell string) *installHost {
	t.Helper()
	h := &installHost{base: t.TempDir(), shell: shell}
	h.layout = layoutUnder(filepath.Join(h.base, "root"))
	bin := filepath.Join(h.base, "bin")
	for _, d := range []string{bin, h.layout.SudoersDir, filepath.Dir(h.layout.Binary), filepath.Dir(h.layout.AgentUnitFile)} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for name, body := range installTools {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil { //nolint:gosec // test tools must be executable
			t.Fatal(err)
		}
	}
	return h
}

// path is a directory of the host.
func (h *installHost) path(p string) string { return filepath.Join(h.base, "root", p) }

// install runs the install script with the given variables and returns its exit status and
// output.
func (h *installHost) install(t *testing.T, env ...string) (int, string) {
	t.Helper()
	script := filepath.Join(h.base, "install.sh")
	if err := os.WriteFile(script, []byte(hostScript(installTemplate, h.layout)), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(h.shell, script)
	cmd.Env = append([]string{"PATH=" + filepath.Join(h.base, "bin") + ":" + os.Getenv("PATH"), "FAKE=" + h.base,
		"BROKERIUM_AGENT_SERVER=brokerium:8443", "BROKERIUM_AGENT_TOKEN=brk1.t", "BROKERIUM_AGENT_URL=https://mirror/agent"}, env...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	var exit *exec.ExitError
	switch {
	case errors.As(err, &exit):
		return exit.ExitCode(), out.String()
	case err != nil:
		t.Fatal(err)
	}
	return 0, out.String()
}

func (h *installHost) read(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func (h *installHost) calls(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(h.base, "calls"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(raw)), "\n")
}

// unitLine returns the value of a setting of a unit file.
func unitLine(unit, key string) string {
	for line := range strings.Lines(unit) {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), key+"="); ok {
			return v
		}
	}
	return ""
}

// installShells are the shells the scripts run in on hosts: sh, which is dash on Debian and
// Ubuntu, and bash.
func installShells(t *testing.T) []string {
	t.Helper()
	var shells []string
	for _, name := range []string{"sh", "dash", "bash"} {
		if path, err := exec.LookPath(name); err == nil {
			shells = append(shells, path)
		}
	}
	if len(shells) == 0 {
		t.Skip("no shell")
	}
	return shells
}

func TestInstallScriptDirectories(t *testing.T) {
	t.Parallel()
	for _, shell := range installShells(t) {
		t.Run(filepath.Base(shell), func(t *testing.T) {
			t.Parallel()
			h := newInstallHost(t, shell)
			l := h.layout
			data1, data2, meta, logs, releases := h.path("data/1"), h.path("data/2"), h.path("meta/kafka"), h.path("var/log/kafka"),
				h.path("srv/kafka")
			code, out := h.install(t, "BROKERIUM_AGENT_KAFKA_DATA_DIRS="+data1+", "+data2+"/", "BROKERIUM_AGENT_KAFKA_METADATA_DIR="+meta,
				"BROKERIUM_AGENT_KAFKA_LOG_DIR="+logs, "BROKERIUM_AGENT_KAFKA_DIR="+releases)
			if code != 0 {
				t.Fatalf("install exited with %d:\n%s", code, out)
			}
			env := h.read(t, l.EnvFile)
			for _, want := range []string{"BROKERIUM_AGENT_PROCESS=systemd\n", "BROKERIUM_AGENT_KAFKA_DATA_DIRS=" + data1 + "," + data2 + "\n",
				"BROKERIUM_AGENT_KAFKA_METADATA_DIR=" + meta + "\n", "BROKERIUM_AGENT_KAFKA_LOG_DIR=" + logs + "\n",
				"BROKERIUM_AGENT_KAFKA_DIR=" + releases + "\n"} {
				if !strings.Contains(env, want) {
					t.Errorf("the environment file lacks %q:\n%s", want, env)
				}
			}
			if strings.Contains(env, "BROKERIUM_AGENT_KAFKA_DATA_DIR=") {
				t.Errorf("the environment file names a single data directory too:\n%s", env)
			}
			kafka := h.read(t, l.KafkaUnitFile)
			if unitLine(kafka, "Environment") != "LOG_DIR="+logs || unitLine(kafka, "ExecStart") != releases+"/current/bin/kafka-server-start.sh ${BROKERIUM_KAFKA_CONFIG}" ||
				!strings.Contains(kafka, "\nEnvironment=BROKERIUM_KAFKA_CONFIG="+l.StateDir+"/server.properties\n") {
				t.Errorf("Kafka unit:\n%s", kafka)
			}
			agent := h.read(t, l.AgentUnitFile)
			if got, want := unitLine(agent, "ReadWritePaths"), strings.Join([]string{l.StateDir, releases, l.ArtifactsDir, "-" + data1, "-" + data2,
				"-" + meta, "-" + logs}, " "); got != want {
				t.Errorf("ReadWritePaths=%s, want %s", got, want)
			}
			calls := h.calls(t)
			for _, want := range []string{"install -d -m 0755 -o brokerium-agent -g kafka " + releases, "install -d -m 0755 -o brokerium-agent -g kafka " + l.ArtifactsDir,
				"install -d -m 2770 -o kafka -g kafka " + data1, "install -d -m 2770 -o kafka -g kafka " + data2,
				"install -d -m 2770 -o kafka -g kafka " + meta, "install -d -m 2770 -o kafka -g kafka " + logs,
				"chown -h brokerium-agent:kafka " + l.StateDir + "/kafka", "systemctl enable --now brokerium-agent.service"} {
				if !slices.Contains(calls, want) {
					t.Errorf("the script did not run %q:\n%s", want, strings.Join(calls, "\n"))
				}
			}
			if info, err := os.Stat(filepath.Join(l.StateDir, "kafka")); err != nil || !info.IsDir() || info.Mode().Perm() != 0o750 {
				t.Errorf("managed directory %v (%v), want mode 0750", info, err)
			}
			_, allowed, _ := strings.Cut(h.read(t, l.SudoersFile), "NOPASSWD: ")
			var want []string
			for _, action := range []string{"start", "stop", "restart", "enable", "disable"} {
				want = append(want, filepath.Join(h.base, "bin", "systemctl")+" "+action+" brokerium-kafka.service")
			}
			if got := strings.Split(strings.TrimSpace(allowed), ", "); !slices.Equal(got, want) {
				t.Errorf("the sudo rule allows %q, want exactly %q", got, want)
			}

			// Running the command of the Nodes page again keeps the directories of the host.
			if code, out := h.install(t); code != 0 {
				t.Fatalf("installing again exited with %d:\n%s", code, out)
			}
			if again := h.read(t, l.EnvFile); again != env {
				t.Errorf("installing again changed the environment file:\n%s\nwas\n%s", again, env)
			}
			// Without a token the script keeps the one of the earlier install, which is how the
			// plan of move-log-dirs gives an enrolled host another data directory.
			data3 := h.path("data/3")
			if code, out := h.install(t, "BROKERIUM_AGENT_TOKEN=", "BROKERIUM_AGENT_KAFKA_DATA_DIRS="+data1+","+data2+","+data3); code != 0 {
				t.Fatalf("installing again without a token exited with %d:\n%s", code, out)
			}
			if again := h.read(t, l.EnvFile); !strings.Contains(again, "BROKERIUM_AGENT_TOKEN=brk1.t\n") ||
				!strings.Contains(again, "BROKERIUM_AGENT_KAFKA_DATA_DIRS="+data1+","+data2+","+data3+"\n") {
				t.Errorf("environment file after installing again without a token:\n%s", again)
			}
			// An empty metadata directory drops it; one data directory goes back to the single form.
			if code, out := h.install(t, "BROKERIUM_AGENT_KAFKA_METADATA_DIR=", "BROKERIUM_AGENT_KAFKA_DATA_DIR="+data1); code != 0 {
				t.Fatalf("installing with one data directory exited with %d:\n%s", code, out)
			}
			env = h.read(t, l.EnvFile)
			if !strings.Contains(env, "BROKERIUM_AGENT_KAFKA_DATA_DIR="+data1+"\n") || strings.Contains(env, "DATA_DIRS") ||
				strings.Contains(env, "METADATA_DIR") || !strings.Contains(env, "BROKERIUM_AGENT_KAFKA_LOG_DIR="+logs+"\n") {
				t.Errorf("environment file after the change:\n%s", env)
			}
		})
	}
}

func TestInstallScriptNeedsATokenOnANewHost(t *testing.T) {
	t.Parallel()
	h := newInstallHost(t, installShells(t)[0])
	if code, out := h.install(t, "BROKERIUM_AGENT_TOKEN="); code != 1 || !strings.Contains(out, "set BROKERIUM_AGENT_TOKEN") {
		t.Errorf("a new host without a token: the script exited with %d:\n%s", code, out)
	}
}

func TestInstallScriptDefaults(t *testing.T) {
	t.Parallel()
	h := newInstallHost(t, installShells(t)[0])
	l := h.layout
	if code, out := h.install(t); code != 0 {
		t.Fatalf("install exited with %d:\n%s", code, out)
	}
	env := h.read(t, l.EnvFile)
	logs := l.StateDir + "/logs"
	for _, want := range []string{"BROKERIUM_AGENT_KAFKA_DATA_DIR=" + l.DataDir + "\n", "BROKERIUM_AGENT_KAFKA_LOG_DIR=" + logs + "\n",
		"BROKERIUM_AGENT_KAFKA_DIR=" + l.KafkaDir + "\n"} {
		if !strings.Contains(env, want) {
			t.Errorf("the environment file lacks %q:\n%s", want, env)
		}
	}
	if got, want := unitLine(h.read(t, l.AgentUnitFile), "ReadWritePaths"), l.StateDir+" "+l.KafkaDir+" "+l.ArtifactsDir+" -"+l.DataDir; got != want {
		t.Errorf("ReadWritePaths=%s, want %s", got, want)
	}
	if unitLine(h.read(t, l.KafkaUnitFile), "Environment") != "LOG_DIR="+logs {
		t.Errorf("Kafka unit:\n%s", h.read(t, l.KafkaUnitFile))
	}
	if info, err := os.Stat(logs); err != nil || !info.IsDir() {
		t.Errorf("log directory %v", err)
	}
	if calls := h.calls(t); !slices.Contains(calls, "chown -h kafka:kafka "+logs) {
		t.Errorf("the log directory in the state was not given to kafka:\n%s", strings.Join(calls, "\n"))
	}
}

func TestInstallScriptRefusesDirectories(t *testing.T) {
	t.Parallel()
	shell := installShells(t)[0]
	tests := []struct {
		name string
		env  func(h *installHost) []string
		want string
	}{
		{"a relative data directory", func(*installHost) []string { return []string{"BROKERIUM_AGENT_KAFKA_DATA_DIR=data"} },
			"unsupported data directory data"},
		{"a parent part", func(h *installHost) []string {
			return []string{"BROKERIUM_AGENT_KAFKA_DATA_DIR=" + h.path("data") + "/../etc"}
		},
			"without . or .. parts"},
		{"a space", func(h *installHost) []string {
			return []string{"BROKERIUM_AGENT_KAFKA_LOG_DIR=" + h.path("kafka logs")}
		},
			"unsupported log directory"},
		{"both forms of the data directories", func(h *installHost) []string {
			return []string{"BROKERIUM_AGENT_KAFKA_DATA_DIR=" + h.path("a"), "BROKERIUM_AGENT_KAFKA_DATA_DIRS=" + h.path("b")}
		}, "not both"},
		{"overlapping data directories", func(h *installHost) []string {
			return []string{"BROKERIUM_AGENT_KAFKA_DATA_DIRS=" + h.path("data") + "," + h.path("data/2")}
		}, "overlap"},
		{"the metadata directory inside a data directory", func(h *installHost) []string {
			return []string{"BROKERIUM_AGENT_KAFKA_DATA_DIR=" + h.path("data"), "BROKERIUM_AGENT_KAFKA_METADATA_DIR=" + h.path("data/meta")}
		}, "overlap"},
		{"the log directory inside a data directory", func(h *installHost) []string {
			return []string{"BROKERIUM_AGENT_KAFKA_DATA_DIR=" + h.path("data"), "BROKERIUM_AGENT_KAFKA_LOG_DIR=" + h.path("data/logs")}
		}, "overlap"},
		{"the releases inside a data directory", func(h *installHost) []string {
			return []string{"BROKERIUM_AGENT_KAFKA_DATA_DIR=" + h.path("data"), "BROKERIUM_AGENT_KAFKA_DIR=" + h.path("data/kafka")}
		}, "overlap"},
		{"data in the agent state", func(h *installHost) []string {
			return []string{"BROKERIUM_AGENT_KAFKA_DATA_DIR=" + h.layout.StateDir + "/data"}
		}, "must be outside"},
		{"a nested log directory in the agent state", func(h *installHost) []string {
			return []string{"BROKERIUM_AGENT_KAFKA_LOG_DIR=" + h.layout.StateDir + "/logs/kafka"}
		}, "must be one of its entries"},
		{"no data directory", func(*installHost) []string { return []string{"BROKERIUM_AGENT_KAFKA_DATA_DIRS=,"} },
			"no Kafka data directory"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := newInstallHost(t, shell)
			code, out := h.install(t, tt.env(h)...)
			if code != 1 || !strings.Contains(out, tt.want) {
				t.Fatalf("exit %d, want 1 with %q:\n%s", code, tt.want, out)
			}
			if calls := h.calls(t); len(calls) > 0 {
				t.Errorf("the script changed the host before it refused the directories:\n%s", strings.Join(calls, "\n"))
			}
			if _, err := os.Stat(h.layout.EnvFile); !os.IsNotExist(err) {
				t.Errorf("the environment file was written: %v", err)
			}
		})
	}
}

func TestInstallScriptTakeoverUnitRule(t *testing.T) {
	t.Parallel()
	h := newInstallHost(t, installShells(t)[0])
	l := h.layout
	rule := func() []string {
		_, allowed, _ := strings.Cut(h.read(t, l.SudoersFile), "NOPASSWD: ")
		return strings.Split(strings.TrimSpace(allowed), ", ")
	}
	systemctl := filepath.Join(h.base, "bin", "systemctl")
	var want []string
	for _, action := range []string{"start", "stop", "restart", "enable", "disable"} {
		want = append(want, systemctl+" "+action+" brokerium-kafka.service")
	}
	takeover := slices.Clone(want)
	for _, action := range []string{"stop", "start", "disable", "enable"} {
		takeover = append(takeover, systemctl+" "+action+" kafka.service")
	}
	if code, out := h.install(t, "BROKERIUM_AGENT_TAKEOVER_UNIT=kafka.service"); code != 0 {
		t.Fatalf("install exited with %d:\n%s", code, out)
	}
	if got := rule(); !slices.Equal(got, takeover) {
		t.Errorf("the sudo rule allows %q, want exactly %q", got, takeover)
	}
	if env := h.read(t, l.EnvFile); !strings.Contains(env, "\nBROKERIUM_AGENT_TAKEOVER_UNIT=kafka.service\n") {
		t.Errorf("the environment file lacks the takeover unit:\n%s", env)
	}
	// Installing again keeps the unit; an empty value drops it.
	if code, out := h.install(t); code != 0 || !slices.Equal(rule(), takeover) {
		t.Errorf("installing again: %d, rule %q\n%s", code, rule(), out)
	}
	if code, out := h.install(t, "BROKERIUM_AGENT_TAKEOVER_UNIT="); code != 0 || !slices.Equal(rule(), want) ||
		strings.Contains(h.read(t, l.EnvFile), "TAKEOVER") {
		t.Errorf("dropping the unit: %d, rule %q\n%s", code, rule(), out)
	}
	before := h.read(t, l.SudoersFile)
	for _, unit := range []string{"kafka", "brokerium-agent.service", "kafka.service, /bin/sh", "kafka:1.service"} {
		if code, _ := h.install(t, "BROKERIUM_AGENT_TAKEOVER_UNIT="+unit); code == 0 {
			t.Errorf("the takeover unit %q is accepted", unit)
		}
	}
	if h.read(t, l.SudoersFile) != before {
		t.Error("a refused takeover unit changed the sudo rule")
	}
}

// TestInstallScriptChecksDirectoriesLikeAgentcfg runs directories through the install script and
// through agentcfg, which checks those of the Add node dialog: both accept them, or both refuse
// them for the same reason.
func TestInstallScriptChecksDirectoriesLikeAgentcfg(t *testing.T) {
	t.Parallel()
	shell := installShells(t)[0]
	tests := []struct {
		name  string
		paths func(h *installHost) agentcfg.HostPaths
		// want is part of both errors; empty when both accept the directories.
		want string
	}{
		{"the defaults", func(*installHost) agentcfg.HostPaths { return agentcfg.HostPaths{} }, ""},
		{"JBOD with every directory", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.path("data/1"), h.path("data/2")}, MetadataDir: h.path("meta"),
				LogDir: h.path("logs"), KafkaDir: h.path("releases")}
		}, ""},
		{"the metadata directory in a data directory", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.path("data/1"), h.path("data/2")}, MetadataDir: h.path("data/2")}
		}, ""},
		{"trailing slashes", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.path("data") + "/"}, LogDir: h.path("logs") + "//"}
		}, ""},
		{"a log directory entry of the agent state", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{LogDir: h.layout.StateDir + "/kafka-logs"}
		}, ""},
		{"a relative data directory", func(*installHost) agentcfg.HostPaths { return agentcfg.HostPaths{DataDirs: []string{"data"}} },
			"data directory"},
		{"a parent part", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.path("data") + "/../etc"}}
		}, "data directory"},
		{"a space", func(h *installHost) agentcfg.HostPaths { return agentcfg.HostPaths{LogDir: h.path("kafka logs")} },
			"log directory"},
		{"the root as the Kafka directory", func(*installHost) agentcfg.HostPaths { return agentcfg.HostPaths{KafkaDir: "/"} },
			"Kafka directory"},
		{"the same data directory twice", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.path("data"), h.path("data")}}
		}, "overlap"},
		{"nested data directories", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.path("data"), h.path("data/2")}}
		}, "overlap"},
		{"the metadata directory inside a data directory", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.path("data")}, MetadataDir: h.path("data/meta")}
		}, "overlap"},
		{"the log directory inside a data directory", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.path("data")}, LogDir: h.path("data/logs")}
		}, "overlap"},
		{"the releases inside a data directory", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.path("data")}, KafkaDir: h.path("data/kafka")}
		}, "overlap"},
		{"a data directory inside the default releases", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.layout.KafkaDir + "/data"}}
		}, "overlap"},
		{"the releases around the log directory", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{LogDir: h.path("srv/kafka/logs"), KafkaDir: h.path("srv/kafka")}
		}, "overlap"},
		{"data in the agent state", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{DataDirs: []string{h.layout.StateDir + "/data"}}
		}, "must be outside"},
		{"the releases in the agent state", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{KafkaDir: h.layout.StateDir + "/releases"}
		}, "must be outside"},
		{"a nested log directory in the agent state", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{LogDir: h.layout.StateDir + "/logs/kafka"}
		}, "must be one of its entries"},
		{"the agent state as the log directory", func(h *installHost) agentcfg.HostPaths {
			return agentcfg.HostPaths{LogDir: h.layout.StateDir}
		}, "must be one of its entries"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := newInstallHost(t, shell)
			l := h.layout
			paths := tt.paths(h).Clean()
			checked := agentcfg.HostLayout{StateDir: l.StateDir, DataDir: l.DataDir, LogDir: l.StateDir + "/" + l.LogDir,
				KafkaDir: l.KafkaDir}.Check(paths)
			code, out := h.install(t, paths.Variables()...)
			switch {
			case tt.want == "" && (checked != nil || code != 0):
				t.Fatalf("agentcfg: %v; the script exited with %d:\n%s", checked, code, out)
			case tt.want != "" && (checked == nil || !strings.Contains(checked.Error(), tt.want)):
				t.Fatalf("agentcfg: %v, want an error with %q", checked, tt.want)
			case tt.want != "" && (code != 1 || !strings.Contains(out, tt.want)):
				t.Fatalf("the script exited with %d, want 1 with %q:\n%s", code, tt.want, out)
			}
		})
	}
}
