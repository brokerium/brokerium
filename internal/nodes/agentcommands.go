// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/agentseal"
	"github.com/brokerium/brokerium/internal/kafkalog"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// DefaultLogLimits are the limits of the Kafka log files of managed nodes unless the configuration
// of their cluster sets others.
func DefaultLogLimits() store.LogLimits {
	return store.LogLimits{MaxAgeDays: int32(kafkalog.DefaultMaxAge / (24 * time.Hour)), MaxFiles: kafkalog.DefaultMaxFiles}
}

// LogLimits are the limits of the Kafka log files of the nodes of a cluster with configuration
// cfg.
func LogLimits(cfg *store.KafkaConfiguration) store.LogLimits {
	if cfg != nil && cfg.Logging != nil {
		return *cfg.Logging
	}
	return DefaultLogLimits()
}

// LogLimitsNeedRestart reports whether node n of cluster c applies new limits of its log files
// only when Kafka starts: log4j2 of Kafka 4 reads its configuration at startup, while the agent
// deletes the rolled files of Kafka 3 itself with the limits it was sent last.
func LogLimitsNeedRestart(c *store.Cluster, n *store.Node) bool {
	var st struct {
		ActiveVersion string `json:"activeVersion"`
		KafkaProcess  *struct {
			Version string `json:"version"`
		} `json:"kafkaProcess"`
	}
	_ = json.Unmarshal(n.Status, &st)
	version := st.ActiveVersion
	if st.KafkaProcess != nil && st.KafkaProcess.Version != "" {
		version = st.KafkaProcess.Version
	}
	if version == "" {
		version = settingsOf(c).KafkaVersion
	}
	return kafkalog.Major(version) != 3
}

// RequireCapability refuses a step on node n whose agent lacks a capability, with an error that
// names the agent version it needs (ADR 0027).
func RequireCapability(n *store.Node, capability string) error {
	return agentcaps.Require(n.Capabilities, capability, n.Name, n.AgentVersion)
}

// Seal encrypts a secret for the agent of node n, which alone can open it.
func Seal(n *store.Node, secret []byte) ([]byte, error) {
	if err := RequireCapability(n, agentcaps.SealedFiles); err != nil {
		return nil, err
	}
	if len(n.SealPublicKey) == 0 {
		return nil, fmt.Errorf("the agent of %s has not announced its seal key yet; wait until it connects", n.Name)
	}
	return agentseal.Seal(n.SealPublicKey, n.ID, secret)
}

// SealProperties seals the entries of server.properties that hold secrets for the agent of node n
// (WriteConfig.sealed_properties).
func SealProperties(n *store.Node, props map[string]string) ([]byte, error) {
	return sealMessage(n, &agentv1.SecretProperties{Properties: props})
}

// SealScram seals SCRAM credentials for the agent of node n (FormatStorage.sealed_scram_credentials).
func SealScram(n *store.Node, creds []*agentv1.ScramCredential) ([]byte, error) {
	return sealMessage(n, &agentv1.ScramCredentials{Credentials: creds})
}

func sealMessage(n *store.Node, m proto.Message) ([]byte, error) {
	if err := RequireCapability(n, agentcaps.SealedConfig); err != nil {
		return nil, err
	}
	raw, err := proto.Marshal(m)
	if err != nil {
		return nil, err
	}
	return Seal(n, raw)
}

// File is a file for the managed directory of an agent. Secret files are sealed for the agent.
type File struct {
	Name    string
	Content []byte
	Secret  bool
}

// WriteFilesCommand builds the WriteFiles command that writes files on node n and removes the
// files no longer wanted.
func WriteFilesCommand(n *store.Node, files []File, remove []string) (*agentv1.Command, error) {
	if err := RequireCapability(n, agentcaps.SealedFiles); err != nil {
		return nil, err
	}
	w := &agentv1.WriteFiles{Remove: remove}
	for _, name := range remove {
		if err := agentcfg.ValidateManagedName(name); err != nil {
			return nil, err
		}
	}
	for _, f := range files {
		if err := agentcfg.ValidateManagedName(f.Name); err != nil {
			return nil, err
		}
		mf := &agentv1.ManagedFile{Name: f.Name, Content: &agentv1.ManagedFile_Plain{Plain: f.Content}}
		if f.Secret {
			sealed, err := Seal(n, f.Content)
			if err != nil {
				return nil, err
			}
			mf.Content = &agentv1.ManagedFile_Sealed{Sealed: sealed}
		}
		w.Files = append(w.Files, mf)
	}
	return &agentv1.Command{Action: &agentv1.Command_WriteFiles{WriteFiles: w}}, nil
}

// Artifact is a file that agents install for Kafka, with the checksum of its publisher.
type Artifact struct {
	Kind, Version, SHA256 string
	// file names the artifact for a version.
	file func(version string) string
	// official is the URL of the publisher for a version and file name.
	official func(version, file string) string
}

// JMXExporter is the Prometheus JMX exporter javaagent that Brokerium installs (#144). Releases
// since 1.1.0 are published on GitHub only.
var JMXExporter = Artifact{Kind: "jmx-exporter", Version: "1.7.0",
	SHA256: "0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9",
	file:   func(v string) string { return "jmx_prometheus_javaagent-" + v + ".jar" },
	official: func(v, file string) string {
		return "https://github.com/prometheus/jmx_exporter/releases/download/" + v + "/" + file
	}}

// URLs lists where agents download the artifact: below the Kafka mirror of the server first, as
// <mirror>/<kind>/<version>/<file>, then from its publisher.
func (a Artifact) URLs(mirror string) []string {
	file := a.file(a.Version)
	var urls []string
	if mirror != "" {
		urls = append(urls, strings.TrimRight(mirror, "/")+"/"+a.Kind+"/"+a.Version+"/"+file)
	}
	return append(urls, a.official(a.Version, file))
}

// InstallArtifactCommand builds the command that installs artifact a on node n.
func InstallArtifactCommand(n *store.Node, a Artifact, mirror string) (*agentv1.Command, error) {
	if err := RequireCapability(n, agentcaps.Artifacts); err != nil {
		return nil, err
	}
	if a.file == nil || a.official == nil {
		return nil, errors.New("unknown artifact")
	}
	return &agentv1.Command{Action: &agentv1.Command_InstallArtifact{InstallArtifact: &agentv1.InstallArtifact{
		Kind: a.Kind, Version: a.Version, Urls: a.URLs(mirror), Sha256: a.SHA256}}}, nil
}
