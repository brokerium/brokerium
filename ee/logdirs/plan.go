// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package logdirs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// MoveParams are the parameters of move-log-dirs. AddDirs join log.dirs; the replicas of the
// broker leave RetireDirs, which then leave log.dirs, and EmptyDirs, which stay.
type MoveParams struct {
	BrokerID            *int32   `json:"brokerId"`
	AddDirs             []string `json:"addDirs"`
	RetireDirs          []string `json:"retireDirs"`
	EmptyDirs           []string `json:"emptyDirs"`
	ThrottleBytesPerSec int64    `json:"throttleBytesPerSec"`
}

// JBOD with KRaft (KIP-858) is early access in Kafka 3.7 and production-ready from 3.8.0; it needs
// metadata.version 3.7-IV2, feature level 17 (KAFKA-16606).
const (
	jbodMajor, jbodMinor = 3, 8
	jbodMetadataLevel    = 17
)

// checkJBOD refuses brokers whose Kafka release or cluster metadata.version does not support
// several log directories with KRaft.
func checkJBOD(s *kafka.Snapshot, b kafka.Broker) error {
	if s.Mode != kafka.ModeKRaft {
		return errors.New("move-log-dirs works on KRaft clusters")
	}
	r, ok := kafka.ParseVersion(b.Version)
	switch {
	case !ok:
		return fmt.Errorf("the Kafka release of broker %d is unknown: several log directories with KRaft (JBOD, KIP-858) need Kafka 3.8.0 or later", b.ID)
	case !r.AtLeast(jbodMajor, jbodMinor):
		return fmt.Errorf("broker %d runs Kafka %s: several log directories with KRaft (JBOD, KIP-858) are supported from Kafka 3.8.0, "+
			"early access in 3.7 and missing before; upgrade the cluster first", b.ID, b.Version)
	}
	for _, f := range s.Features {
		if f.Name != "metadata.version" {
			continue
		}
		if f.Finalized < jbodMetadataLevel {
			return fmt.Errorf("metadata.version is %s: several log directories with KRaft need 3.7-IV2 or later; finalize the upgrade first (finalize-upgrade)",
				cluster.MetadataVersionName(f.Finalized))
		}
		return nil
	}
	return errors.New("the cluster does not report its metadata.version, which must be 3.7-IV2 or later for several log directories")
}

// change is what move-log-dirs does to the log directories of a broker.
type change struct {
	// current is the log.dirs the broker runs with, in the order of its agent.
	current            []string
	add, retire, empty []string
	// kept receive the replicas: current and added directories without retired and emptied ones.
	kept []string
	// final is log.dirs at the end: current directories without retired ones, then added ones.
	final []string
	// missing are added directories that the agent does not report yet.
	missing []string
}

// cleanDirs drops the spaces around directories and their trailing slashes and checks them like
// the install script.
func cleanDirs(field string, dirs []string) ([]string, error) {
	out := agentcfg.HostPaths{DataDirs: dirs}.Clean().DataDirs
	for i, d := range out {
		if err := agentcfg.ValidateDir(d); err != nil {
			return nil, fmt.Errorf("%s: %w", field, err)
		}
		if slices.Contains(out[:i], d) {
			return nil, fmt.Errorf("%s names %s twice", field, d)
		}
	}
	return out, nil
}

func without(dirs []string, drop ...[]string) []string {
	var out []string
	for _, d := range dirs {
		if !slices.ContainsFunc(drop, func(set []string) bool { return slices.Contains(set, d) }) {
			out = append(out, d)
		}
	}
	return out
}

func inside(dir, base string) bool { return dir == base || strings.HasPrefix(dir, base+"/") }

// newChange checks the parameters against the log directories of broker b: live are those it
// runs with, reported the directories of its agent; role is the role of its node.
func newChange(params MoveParams, b int32, live []string, reported agentcfg.HostPaths, role string, docker bool) (change, error) {
	var c change
	var err error
	if c.add, err = cleanDirs("addDirs", params.AddDirs); err != nil {
		return c, err
	}
	if c.retire, err = cleanDirs("retireDirs", params.RetireDirs); err != nil {
		return c, err
	}
	if c.empty, err = cleanDirs("emptyDirs", params.EmptyDirs); err != nil {
		return c, err
	}
	if len(c.add)+len(c.retire)+len(c.empty) == 0 {
		return c, errors.New("give directories to add (addDirs), to retire (retireDirs) or to empty (emptyDirs)")
	}
	for _, d := range live {
		if !slices.Contains(reported.DataDirs, d) {
			return c, fmt.Errorf("broker %d uses %s, which its agent does not report as a data directory", b, d)
		}
	}
	for _, d := range reported.DataDirs {
		if slices.Contains(live, d) {
			c.current = append(c.current, d)
		}
	}
	for _, d := range c.add {
		for _, o := range c.current {
			if inside(d, o) || inside(o, d) {
				return c, fmt.Errorf("broker %d already has %s, which %s overlaps", b, o, d)
			}
		}
		for _, o := range c.add {
			if o != d && inside(d, o) {
				return c, fmt.Errorf("the directories to add %s and %s overlap", o, d)
			}
		}
		if !slices.Contains(reported.DataDirs, d) {
			c.missing = append(c.missing, d)
		}
	}
	if docker && len(c.missing) > 0 {
		return c, fmt.Errorf("the data directories of Docker nodes are %s; %s is not one of them",
			strings.Join(reported.DataDirs, ", "), strings.Join(c.missing, ", "))
	}
	for field, dirs := range map[string][]string{"retireDirs": c.retire, "emptyDirs": c.empty} {
		for _, d := range dirs {
			if !slices.Contains(c.current, d) {
				return c, fmt.Errorf("%s: %s is not a log directory of broker %d, which has %s", field, d, b, strings.Join(c.current, ", "))
			}
		}
	}
	for _, d := range c.retire {
		if slices.Contains(c.empty, d) {
			return c, fmt.Errorf("%s is to be retired and to be emptied; choose one", d)
		}
	}
	c.kept = append(without(c.current, c.retire, c.empty), c.add...)
	if len(c.kept) == 0 {
		return c, fmt.Errorf("no log directory of broker %d would keep its replicas", b)
	}
	c.final = append(without(c.current, c.retire), c.add...)
	meta := ""
	if !docker {
		meta = reported.MetadataDir
	}
	switch {
	case meta != "" && slices.Contains(c.retire, meta):
		return c, fmt.Errorf("%s is the metadata directory of broker %d (metadata.log.dir); it stays in log.dirs", meta, b)
	case meta == "" && len(c.current) > 0 && slices.Contains(c.retire, c.current[0]) && role != nodes.RoleBroker:
		return c, fmt.Errorf("the metadata log of node %d lives in its first data directory %s, which a controller keeps: "+
			"the quorum knows the controller by that directory", b, c.current[0])
	}
	return c, nil
}

// sizes sums up the data and the free space that broker b reports for directories.
func sizes(b kafka.Broker, dirs []string) (data, usable int64, known bool) {
	known = true
	for _, d := range dirs {
		i := slices.IndexFunc(b.LogDirs, func(l kafka.LogDir) bool { return l.Path == d })
		if i < 0 || b.LogDirs[i].UsableBytes < 0 {
			known = false
			continue
		}
		data += b.LogDirs[i].DataBytes
		usable += b.LogDirs[i].UsableBytes
	}
	return data, usable, known
}

func (s *Service) planMove(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	var params MoveParams
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&params); err != nil {
		return nil, fmt.Errorf("invalid parameters: %w", err)
	}
	if p.View.Snapshot == nil {
		return nil, errors.New("the cluster is unreachable")
	}
	if params.BrokerID == nil {
		return nil, errors.New("brokerId is required")
	}
	i := slices.IndexFunc(p.View.Snapshot.Brokers, func(b kafka.Broker) bool { return b.ID == *params.BrokerID })
	if i < 0 {
		return nil, fmt.Errorf("broker %d is not in the cluster", *params.BrokerID)
	}
	b := p.View.Snapshot.Brokers[i]
	if !b.Alive || b.Fenced {
		return nil, fmt.Errorf("broker %d does not serve; its log directories change while it does", b.ID)
	}
	if err := checkJBOD(p.View.Snapshot, b); err != nil {
		return nil, err
	}
	list, err := s.Nodes.ListNodes(ctx, p.Cluster.ID)
	if err != nil {
		return nil, err
	}
	n, err := nodes.ManagedBroker(p.Cluster, list, b.ID)
	if err != nil {
		return nil, fmt.Errorf("move-log-dirs changes the log.dirs of brokers that Brokerium runs: %w", err)
	}
	docker := p.Cluster.Provider == store.ProviderDocker
	if !docker {
		if err := nodes.RequireCapability(n, agentcaps.Paths); err != nil {
			return nil, err
		}
	}
	reported, ok := nodes.ReportedPaths(n)
	if !ok || len(reported.DataDirs) == 0 {
		return nil, fmt.Errorf("the agent of %s does not report its data directories", n.Name)
	}
	live := make([]string, 0, len(b.LogDirs))
	for _, d := range b.LogDirs {
		if d.Error != "" {
			return nil, fmt.Errorf("the log directory %s of broker %d is offline: %s", d.Path, b.ID, d.Error)
		}
		live = append(live, d.Path)
	}
	if len(live) == 0 {
		return nil, fmt.Errorf("broker %d does not report its log directories (DescribeLogDirs)", b.ID)
	}
	c, err := newChange(params, b.ID, live, reported, n.Role, docker)
	if err != nil {
		return nil, err
	}
	restarts := 0
	if len(c.add) > 0 {
		restarts++
	}
	if len(c.retire) > 0 {
		restarts++
	}
	if restarts > 0 && !p.View.Capabilities.RestartNodes {
		return nil, errors.New("move-log-dirs restarts the broker, which this cluster cannot do now: " + strings.Join(p.View.Capabilities.Notes, " "))
	}
	sources := append(slices.Clone(c.retire), c.empty...)
	data, _, _ := sizes(b, sources)
	if _, usable, known := sizes(b, c.kept); known && len(sources) > 0 && data > usable {
		return nil, fmt.Errorf("the replicas in %s take %s, more than the %s free in %s", strings.Join(sources, ", "), ops.HumanBytes(data),
			ops.HumanBytes(usable), strings.Join(c.kept, ", "))
	}
	throttle := params.ThrottleBytesPerSec
	if throttle <= 0 {
		throttle = ops.DefaultThrottle
	}

	doc := ops.PlanDoc{Warnings: []string{}, DataToMoveBytes: data, Details: map[string]any{
		"brokerId": b.ID, "node": n.Name, "logDirs": c.current, "newLogDirs": c.final, "addDirs": c.add, "retireDirs": c.retire,
		"emptyDirs": c.empty, "throttleBytesPerSec": throttle,
	}}
	steps := []ops.StepSpec{{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}}}
	if len(c.add) > 0 {
		if len(c.missing) > 0 {
			paths := agentcfg.HostPaths{DataDirs: append(slices.Clone(reported.DataDirs), c.missing...), MetadataDir: reported.MetadataDir,
				LogDir: reported.LogDir, KafkaDir: reported.KafkaDir}
			if err := agentcfg.AgentHost.Check(paths); err != nil {
				return nil, fmt.Errorf("the install script would refuse the data directories %s: %w", strings.Join(paths.DataDirs, ","), err)
			}
			command := s.reinstall(agentcfg.HostPaths{DataDirs: paths.DataDirs})
			doc.Details["installCommand"] = command
			doc.Warnings = append(doc.Warnings, fmt.Sprintf("The agent of %s does not report %s yet. Run this command on the host; it keeps the "+
				"other settings of the host, and the operation waits until the agent reports the directories: %s", n.Name,
				strings.Join(c.missing, ", "), command))
			steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Wait until the agent of %s reports %s", n.Name, strings.Join(c.missing, ", ")),
				Kind: KindWaitAgent, Args: waitAgentArgs{Node: n.ID, Name: n.Name, Dirs: c.add, Command: command}})
		}
		steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Add %s to log.dirs of %s", strings.Join(c.add, ", "), n.Name), Kind: KindSave,
			Args: saveArgs{Node: n.ID, BrokerID: b.ID, Dirs: append(slices.Clone(c.current), c.add...)}})
		steps = append(steps, nodes.LogDirSteps(p, n, true)...)
	}
	if len(sources) > 0 {
		limit := throttleArgs{BrokerID: b.ID, RateBytesPerSec: throttle}
		moves := moveArgs{BrokerID: b.ID, From: sources, To: c.kept, TimeoutSeconds: waitSeconds(data, throttle)}
		steps = append(steps,
			ops.StepSpec{Name: fmt.Sprintf("Throttle the moves between the directories of broker %d to %s/s", b.ID, ops.HumanBytes(throttle)),
				Kind: KindThrottle, Args: limit},
			ops.StepSpec{Name: fmt.Sprintf("Move the replicas of broker %d off %s", b.ID, strings.Join(sources, ", ")), Kind: KindMove, Args: moves},
			ops.StepSpec{Name: fmt.Sprintf("Wait until %s hold no replicas of broker %d", strings.Join(sources, ", "), b.ID), Kind: KindWaitMoves,
				Args: moves},
			ops.StepSpec{Name: fmt.Sprintf("Remove the throttle of broker %d", b.ID), Kind: KindClearThrottle, AlwaysRun: true,
				Args: throttleArgs{BrokerID: b.ID}},
			ops.StepSpec{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}})
		doc.Warnings = append(doc.Warnings, fmt.Sprintf("Kafka may place new partitions in %s while the replicas move; the operation moves them too.",
			strings.Join(sources, ", ")))
	}
	if len(c.retire) > 0 {
		steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Remove %s from log.dirs of %s", strings.Join(c.retire, ", "), n.Name),
			Kind: KindSave, Args: saveArgs{Node: n.ID, BrokerID: b.ID, Dirs: c.final, Retired: c.retire}})
		steps = append(steps, nodes.LogDirSteps(p, n, false)...)
		afterwards := fmt.Sprintf("Afterwards %s hold no data of Kafka and can be removed from the host of %s: run %s there so that "+
			"its agent no longer uses them, then delete them.", strings.Join(c.retire, ", "), n.Name,
			s.reinstall(agentcfg.HostPaths{DataDirs: without(append(slices.Clone(reported.DataDirs), c.missing...), c.retire)}))
		if docker {
			afterwards = fmt.Sprintf("Afterwards %s hold no data of Kafka; the volumes of the Docker node %s stay until the node is removed.",
				strings.Join(c.retire, ", "), n.Name)
		}
		doc.Details["removable"] = c.retire
		doc.Details["afterwards"] = afterwards
		doc.Warnings = append(doc.Warnings, afterwards)
	}
	if restarts > 0 {
		steps = append(steps, ops.StepSpec{Name: "Elect preferred leaders", Kind: ops.KindElectPreferred, Args: ops.ReassignArgs{}})
		doc.Details["restart"] = []string{n.Name}
	}
	doc.Summary = summary(b.ID, n.Name, c, data, restarts)
	return &ops.Planned{Doc: doc, Steps: steps}, nil
}

func (s *Service) reinstall(paths agentcfg.HostPaths) string {
	if s.ReinstallCommand == nil {
		return strings.Join(paths.Variables(), " ")
	}
	return s.ReinstallCommand(paths)
}

// waitSeconds is how long the moves of data bytes at rate bytes per second may take: three times
// the throttled time and at least half an hour.
func waitSeconds(data, rate int64) int {
	return int(max(30*time.Minute, time.Duration(3*data/max(rate, 1))*time.Second+15*time.Minute) / time.Second)
}

func summary(broker int32, node string, c change, data int64, restarts int) string {
	var parts []string
	if len(c.add) > 0 {
		parts = append(parts, "add "+strings.Join(c.add, ", "))
	}
	if sources := append(slices.Clone(c.retire), c.empty...); len(sources) > 0 {
		parts = append(parts, fmt.Sprintf("move %s of replicas off %s", ops.HumanBytes(data), strings.Join(sources, ", ")))
	}
	if len(c.retire) > 0 {
		parts = append(parts, "retire "+strings.Join(c.retire, ", "))
	}
	out := fmt.Sprintf("Broker %d (%s): %s", broker, node, strings.Join(parts, ", then "))
	switch restarts {
	case 0:
		return out + "; no restart."
	case 1:
		return out + "; " + node + " restarts once."
	default:
		return out + "; " + node + " restarts twice."
	}
}
