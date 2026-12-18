// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"bytes"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/brokerium/brokerium/internal/agentcaps"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// helloServer hands out the hello of every session and keeps the session open.
type helloServer struct {
	agentv1.UnimplementedAgentServiceServer
	hellos chan *agentv1.Hello
}

func (s *helloServer) Connect(stream agentv1.AgentService_ConnectServer) error {
	in, err := stream.Recv()
	if err != nil {
		return err
	}
	s.hellos <- in.GetHello()
	<-stream.Context().Done()
	return nil
}

func TestHelloAnnouncesCapabilitiesAndTheSealKey(t *testing.T) {
	t.Setenv("JAVA_HOME", t.TempDir())
	tests := []struct {
		name    string
		process string
		want    []string
	}{
		{"systemd", "systemd", agentcaps.All()},
		{"child process", "child", []string{agentcaps.SealedFiles, agentcaps.Artifacts, agentcaps.HostFacts, agentcaps.Paths, agentcaps.Logging}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &helloServer{hellos: make(chan *agentv1.Hello, 1)}
			var key []byte
			runMTLSWith(t, s, false, func(a *Agent) {
				a.cfg.Process, a.kafka.cfg.Process = tt.process, tt.process
				a.kafka.run, a.kafka.proc, a.kafka.host = (&commands{}).run, fstest.MapFS{}, fstest.MapFS{}
				key = a.seal.PublicKey()
			})
			select {
			case hello := <-s.hellos:
				if !slices.Equal(hello.GetCapabilities(), tt.want) {
					t.Errorf("capabilities %q, want %q", hello.GetCapabilities(), tt.want)
				}
				if !bytes.Equal(hello.GetSealPublicKey(), key) || len(key) != 32 {
					t.Errorf("seal key %x, want %x", hello.GetSealPublicKey(), key)
				}
				facts := hello.GetStatus().GetHostFacts()
				if facts == nil || facts.GetCollectedMs() == 0 || hello.GetStatus().GetPaths() == nil {
					t.Errorf("the hello carries no host facts or paths: %v", hello.GetStatus())
				}
			case <-time.After(20 * time.Second):
				t.Fatal("no hello")
			}
		})
	}
}

// TestKafkaResumesBeforeEnrollment reboots a host whose agent cannot enroll: Kafka of the unit of
// the installer starts anyway, and its unit is enabled.
func TestKafkaResumesBeforeEnrollment(t *testing.T) {
	t.Setenv("JAVA_HOME", t.TempDir())
	s := &statusServer{statuses: []error{nil}, enroll: status.Error(codes.PermissionDenied, "join token is invalid, used or expired")}
	cmds := &commands{}
	isActive := "/usr/bin/systemctl is-active --quiet " + kafkaUnit
	cmds.reply = func(_ string, args []string) ([]byte, error) {
		if slices.Contains(args, "is-active") {
			return nil, errors.New("exit status 3")
		}
		return autostart(false)("", args)
	}
	done := runMTLSWith(t, s, true, func(a *Agent) {
		a.cfg.Process = "systemd"
		k := a.kafka
		k.cfg.Process, k.root, k.run, k.systemctl, k.proc, k.host = "systemd", false, cmds.run, "/usr/bin/systemctl", fstest.MapFS{}, fstest.MapFS{}
		home := t.TempDir()
		k.state = nodeState{ActiveVersion: "4.3.1", Installed: map[string]string{"4.3.1": home}, Running: true}
		if err := os.WriteFile(k.configPath(), []byte("process.roles=broker\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(home, k.currentLink()); err != nil {
			t.Fatal(err)
		}
	})
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "join token is invalid") {
			t.Fatalf("Run = %v, want the refused enrollment", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the enrollment did not fail")
	}
	calls := cmds.take()
	for _, want := range []string{isActive, sudo("restart"), sudo("enable")} {
		if !slices.Contains(calls, want) {
			t.Errorf("the agent ran %q, without %q", calls, want)
		}
	}
}

func TestStatusesCarryNewHostFactsOnly(t *testing.T) {
	t.Parallel()
	k := newArtifactKafka(t)
	k.proc, k.host = fstest.MapFS{}, fstest.MapFS{}
	k.javaAt = time.Now().Add(time.Hour)
	first := k.refreshFacts()
	if k.facts() != first {
		t.Fatal("facts are not the ones read last")
	}
	if second := k.refreshFacts(); second == first || k.facts() != second {
		t.Error("reading the facts again kept the old ones")
	}
	if k.Status().GetHostFacts() != nil {
		t.Error("a plain status carries host facts")
	}
}
