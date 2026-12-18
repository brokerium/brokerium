// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"time"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/kafkalog"
)

// logLimits are the limits of the Kafka log files that the server sent with WriteConfig.
type logLimits struct {
	MaxAgeDays int32 `json:"maxAgeDays"`
	MaxFiles   int32 `json:"maxFiles"`
}

func (l *logLimits) kafkalog() kafkalog.Limits {
	return kafkalog.Limits{MaxAge: time.Duration(l.MaxAgeDays) * 24 * time.Hour, MaxFiles: int(l.MaxFiles)}
}

// writeLogging writes the logging configuration of the Kafka line of release version into the
// managed directory and returns the KAFKA_LOG4J_OPTS that selects it. Without limits from the
// server, and on adopted nodes, Kafka keeps the configuration of its release and the option is
// empty. The caller holds k.mu.
func (k *Kafka) writeLogging(version string) (string, error) {
	limits := k.state.Logging
	major := kafkalog.Major(version)
	if limits == nil || k.Adopted() || !kafkalog.Supported(major) {
		return "", nil
	}
	content, err := kafkalog.Config(major, limits.kafkalog())
	if err != nil {
		return "", err
	}
	name := kafkalog.FileName(major)
	if err := k.writeManaged(name, content); err != nil {
		return "", fmt.Errorf("writing the logging configuration: %w", err)
	}
	opts := kafkalog.Option(major, filepath.Join(k.managedDir(), name))
	if err := agentcfg.ValidateLog4jOpts(opts, k.managedDir()); err != nil {
		return "", err
	}
	return opts, nil
}

// reservedFiles are the managed files the agent writes itself.
var reservedFiles = map[string]bool{kafkalog.FileName(3): true, kafkalog.FileName(4): true}

// pruneLogs deletes the rolled log files of Kafka 3 beyond the limits: log4j 1 keeps them
// forever. log4j2 of Kafka 4 deletes them itself.
func (k *Kafka) pruneLogs(now time.Time) {
	k.mu.Lock()
	limits, version := k.state.Logging, k.state.ActiveVersion
	k.mu.Unlock()
	if limits == nil || k.Adopted() || kafkalog.Major(version) != 3 {
		return
	}
	removed, err := kafkalog.Prune(k.logDir(), limits.kafkalog(), now)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		k.log.Warn("deleting old Kafka log files", "dir", k.logDir(), "error", err)
	}
	if len(removed) > 0 {
		k.log.Info("deleted old Kafka log files", "dir", k.logDir(), "files", len(removed))
	}
}
