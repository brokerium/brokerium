// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

// Package agentcfg holds the rules for the configuration the server sends to agents. Agents
// write it to server.properties and into the environment of the Kafka service, so the server
// checks it before sending and the agent again before writing. The directories of a host follow
// the rules of the install script, which the agent checks at start and the server before it
// renders them.
package agentcfg

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/brokerium/brokerium/internal/agenthost"
)

var (
	propertyRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	heapRe     = regexp.MustCompile(`^-Xm[sx][1-9][0-9]*[kKmMgG]?$`)
	labelRe    = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)
	numericRe  = regexp.MustCompile(`^[0-9]+$`)
	rackRe     = regexp.MustCompile(`^[A-Za-z0-9._-]{0,64}$`)
	dataDirRe  = regexp.MustCompile(`^/[A-Za-z0-9._/@:+-]*$`)
	userRe     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	// sudoers needs no escapes for these characters in the arguments of a command.
	takeoverUnitRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.@-]{0,200}\.service$`)
)

// ValidateTakeoverUnit checks the operator's systemd unit of an adopted node, which the install
// script lets the agent stop, start, disable and enable (ADR 0028): the name of a service of
// letters, digits and _.@- that is not one of Brokerium.
func ValidateTakeoverUnit(unit string) error {
	if !takeoverUnitRe.MatchString(unit) {
		return fmt.Errorf("%q: use the name of a systemd service of letters, digits and _.@-, such as kafka.service", unit)
	}
	if strings.HasPrefix(unit, "brokerium-") {
		return fmt.Errorf("%s is a unit of Brokerium, not the operator's unit that runs Kafka", unit)
	}
	return nil
}

// Validate checks the properties and heap options of a WriteConfig command.
func Validate(props map[string]string, heap string) error {
	for k, v := range props {
		if !propertyRe.MatchString(k) {
			return fmt.Errorf("property name %q: only letters, digits, '.', '_' and '-' are allowed", k)
		}
		if strings.IndexFunc(v, unicode.IsControl) >= 0 {
			return fmt.Errorf("property %s: control characters are not allowed in values", k)
		}
	}
	return ValidateHeap(heap)
}

// ValidateHost accepts the hosts that listeners advertise: a DNS name made of RFC 1123 labels
// separated by dots, or an IPv4 or IPv6 address. Names of numbers only, such as 10.0.0.256, are
// mistyped addresses.
func ValidateHost(host string) error {
	if net.ParseIP(host) != nil {
		return nil
	}
	if host == "" {
		return errors.New("the host is empty")
	}
	labels := strings.Split(host, ".")
	numeric := true
	for _, l := range labels {
		if !labelRe.MatchString(l) {
			return fmt.Errorf("host %q is neither a DNS name nor an IP address", host)
		}
		numeric = numeric && numericRe.MatchString(l)
	}
	if numeric || len(host) > 253 {
		return fmt.Errorf("host %q is neither a DNS name nor an IP address", host)
	}
	return nil
}

// ValidateRack allows broker.rack values of at most 64 letters, digits, '.', '_' and '-'; empty
// means no rack.
func ValidateRack(rack string) error {
	if !rackRe.MatchString(rack) {
		return fmt.Errorf("rack %q: use at most 64 letters, digits, '.', '_' and '-'", rack)
	}
	return nil
}

// ValidateDataDir allows the Kafka data directories that agents report: absolute paths of
// letters, digits and "._/@:+-". log.dirs separates directories with commas.
func ValidateDataDir(dir string) error {
	if !dataDirRe.MatchString(dir) {
		return fmt.Errorf("data directory %q: use an absolute path of letters, digits and ._/@:+-", dir)
	}
	return nil
}

// maxPath is the longest directory the agent and the install script accept.
const maxPath = 1024

// ValidateDir allows the directories that the install script accepts: absolute paths of letters,
// digits and "._/@:+-" without "." or ".." parts, empty parts or a trailing slash, other than "/".
func ValidateDir(dir string) error {
	if !dataDirRe.MatchString(dir) || len(dir) > maxPath || dir == "/" || filepath.Clean(dir) != dir {
		return fmt.Errorf("directory %q: use an absolute path of letters, digits and ._/@:+- without . or .. parts", dir)
	}
	return nil
}

// ParseDirs splits a comma-separated list of directories, as in BROKERIUM_AGENT_KAFKA_DATA_DIRS
// and log.dirs.
func ParseDirs(list string) []string {
	var dirs []string
	for _, d := range strings.Split(list, ",") {
		if d = strings.TrimSpace(d); d != "" {
			dirs = append(dirs, d)
		}
	}
	return dirs
}

// inside reports whether dir is base or lies below it.
func inside(dir, base string) bool {
	return dir == base || strings.HasPrefix(dir, base+"/")
}

// ValidateLayout checks the Kafka directories of a host together, as the install script does: at
// least one data directory, each valid, no two of them the same or one inside another; a metadata
// directory, when set, that is one of the data directories or apart from all of them; and a log
// directory apart from both.
func ValidateLayout(dataDirs []string, metadataDir, logDir string) error {
	if len(dataDirs) == 0 {
		return errors.New("no Kafka data directory")
	}
	for i, d := range dataDirs {
		if err := ValidateDir(d); err != nil {
			return fmt.Errorf("data %w", err)
		}
		for _, other := range dataDirs[:i] {
			if inside(d, other) || inside(other, d) {
				return fmt.Errorf("data directories %s and %s overlap", other, d)
			}
		}
	}
	storage := dataDirs
	if metadataDir != "" {
		if err := ValidateDir(metadataDir); err != nil {
			return fmt.Errorf("metadata %w", err)
		}
		if !slices.Contains(dataDirs, metadataDir) {
			for _, d := range dataDirs {
				if inside(metadataDir, d) || inside(d, metadataDir) {
					return fmt.Errorf("the metadata directory %s overlaps the data directory %s", metadataDir, d)
				}
			}
			storage = append(slices.Clone(dataDirs), metadataDir)
		}
	}
	if logDir == "" {
		return nil
	}
	if err := ValidateDir(logDir); err != nil {
		return fmt.Errorf("log %w", err)
	}
	for _, d := range storage {
		if inside(logDir, d) || inside(d, logDir) {
			return fmt.Errorf("the log directory %s overlaps the Kafka data in %s", logDir, d)
		}
	}
	return nil
}

// HostPaths are the Kafka directories that the install script of a host takes as
// BROKERIUM_AGENT_KAFKA_DATA_DIRS, BROKERIUM_AGENT_KAFKA_METADATA_DIR, BROKERIUM_AGENT_KAFKA_LOG_DIR
// and BROKERIUM_AGENT_KAFKA_DIR; empty ones keep what the host has or the defaults.
type HostPaths struct {
	DataDirs    []string `json:"dataDirs,omitempty"`
	MetadataDir string   `json:"metadataDir,omitempty"`
	LogDir      string   `json:"logDir,omitempty"`
	KafkaDir    string   `json:"kafkaDir,omitempty"`
}

// Empty reports whether p sets no directory.
func (p HostPaths) Empty() bool {
	return len(p.DataDirs) == 0 && p.MetadataDir == "" && p.LogDir == "" && p.KafkaDir == ""
}

// Clean returns p as the install script reads it: without the spaces around directories, empty
// data directories and trailing slashes.
func (p HostPaths) Clean() HostPaths {
	out := HostPaths{MetadataDir: trimDir(p.MetadataDir), LogDir: trimDir(p.LogDir), KafkaDir: trimDir(p.KafkaDir)}
	for _, d := range p.DataDirs {
		if d = trimDir(d); d != "" {
			out.DataDirs = append(out.DataDirs, d)
		}
	}
	return out
}

func trimDir(dir string) string {
	dir = strings.TrimSpace(dir)
	for len(dir) > 1 && strings.HasSuffix(dir, "/") {
		dir = dir[:len(dir)-1]
	}
	return dir
}

// Variables are the variables of the install script that set the directories of p.
func (p HostPaths) Variables() []string {
	var out []string
	for _, v := range []struct{ name, value string }{
		{"BROKERIUM_AGENT_KAFKA_DATA_DIRS", strings.Join(p.DataDirs, ",")},
		{"BROKERIUM_AGENT_KAFKA_METADATA_DIR", p.MetadataDir},
		{"BROKERIUM_AGENT_KAFKA_LOG_DIR", p.LogDir},
		{"BROKERIUM_AGENT_KAFKA_DIR", p.KafkaDir},
	} {
		if v.value != "" {
			out = append(out, v.name+"="+v.value)
		}
	}
	return out
}

// HostLayout is where a host keeps the state of its agent and the Kafka directories that the
// install script uses when none are given.
type HostLayout struct {
	StateDir, DataDir, LogDir, KafkaDir string
}

// AgentHost is the layout of the hosts that the install script sets up.
var AgentHost = HostLayout{StateDir: agenthost.StateDir, DataDir: agenthost.DataDir,
	LogDir: agenthost.StateDir + "/" + agenthost.LogDir, KafkaDir: agenthost.KafkaDir}

// Check checks the directories of a host as the install script does before it changes anything,
// with the defaults of l for those p leaves empty: the rules of ValidateLayout, a Kafka directory
// apart from the data and the log directory, data and Kafka directories outside the agent state,
// and a log directory in it only as one of its entries.
func (l HostLayout) Check(p HostPaths) error {
	p = p.Clean()
	data := p.DataDirs
	if len(data) == 0 {
		data = []string{l.DataDir}
	}
	logs, kafka := cmp.Or(p.LogDir, l.LogDir), cmp.Or(p.KafkaDir, l.KafkaDir)
	if err := ValidateLayout(data, p.MetadataDir, logs); err != nil {
		return err
	}
	if err := ValidateDir(kafka); err != nil {
		return fmt.Errorf("the Kafka %w", err)
	}
	storage := data
	if p.MetadataDir != "" && !slices.Contains(data, p.MetadataDir) {
		storage = append(slices.Clone(data), p.MetadataDir)
	}
	for _, d := range storage {
		switch {
		case inside(kafka, d) || inside(d, kafka):
			return fmt.Errorf("the Kafka directory %s overlaps the Kafka data in %s", kafka, d)
		case inside(d, l.StateDir):
			return fmt.Errorf("the Kafka data in %s must be outside %s, which belongs to the agent", d, l.StateDir)
		}
	}
	switch rest, inState := strings.CutPrefix(logs, l.StateDir+"/"); {
	case inside(logs, kafka) || inside(kafka, logs):
		return fmt.Errorf("the log directory %s and the Kafka directory %s overlap", logs, kafka)
	case inside(kafka, l.StateDir):
		return fmt.Errorf("the Kafka directory %s must be outside %s, which belongs to the agent", kafka, l.StateDir)
	case logs == l.StateDir || (inState && strings.Contains(rest, "/")):
		return fmt.Errorf("a log directory in %s must be one of its entries, such as %s", l.StateDir, l.LogDir)
	}
	return nil
}

var managedPartRe = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._-]*$`)

// ValidateManagedName allows the names of files below the managed directory of an agent: parts of
// letters, digits, '.', '_' and '-' separated by '/', none of them starting with '.', at most 255
// characters.
func ValidateManagedName(name string) error {
	if name == "" || len(name) > 255 {
		return fmt.Errorf("file name %q: use 1 to 255 characters", name)
	}
	for _, part := range strings.Split(name, "/") {
		if !managedPartRe.MatchString(part) {
			return fmt.Errorf("file name %q: use parts of letters, digits, '.', '_' and '-' separated by '/', none starting with '.'", name)
		}
	}
	return nil
}

// managedFile checks that path names a file below the managed directory.
func managedFile(path, managedDir string) error {
	name, ok := strings.CutPrefix(path, managedDir+"/")
	if !ok || managedDir == "" {
		return fmt.Errorf("%s is not a file in the managed directory %s", path, managedDir)
	}
	return ValidateManagedName(name)
}

// Limits of the bounded Kafka log files.
const (
	MaxLogAgeDays = 3650
	MaxLogFiles   = 10000
)

// ValidateLogging checks the limits of the bounded Kafka log files.
func ValidateLogging(maxAgeDays, maxFiles int32) error {
	switch {
	case maxAgeDays < 1 || maxAgeDays > MaxLogAgeDays:
		return fmt.Errorf("logging: keep rolled files 1 to %d days, not %d", MaxLogAgeDays, maxAgeDays)
	case maxFiles < 1 || maxFiles > MaxLogFiles:
		return fmt.Errorf("logging: keep 1 to %d rolled files of each log, not %d", MaxLogFiles, maxFiles)
	}
	return nil
}

var javaAgentRe = regexp.MustCompile(`^-javaagent:(/[A-Za-z0-9._/@+-]+\.jar)=([A-Za-z0-9.-]+|\[[0-9A-Fa-f:.]+\]):([0-9]{1,5}):(/[A-Za-z0-9._/@+-]+)$`)

// JavaAgent is the KAFKA_OPTS that loads the javaagent jar, listening on host and port with the
// configuration file config. Hosts that are IPv6 addresses are written in brackets.
func JavaAgent(jar, host string, port int, config string) string {
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return fmt.Sprintf("-javaagent:%s=%s:%d:%s", jar, host, port, config)
}

// ValidateKafkaOpts allows KAFKA_OPTS that are empty or load one javaagent: a jar below the
// artifacts directory, listening on a host and a port, with a file of the managed directory as
// its configuration.
func ValidateKafkaOpts(opts, artifactsDir, managedDir string) error {
	if opts == "" {
		return nil
	}
	m := javaAgentRe.FindStringSubmatch(opts)
	if m == nil {
		return fmt.Errorf("KAFKA_OPTS %q: only -javaagent:<jar>=<host>:<port>:<configuration file> is allowed", opts)
	}
	jar, host, port, config := m[1], m[2], m[3], m[4]
	if filepath.Clean(jar) != jar || artifactsDir == "" || !strings.HasPrefix(jar, artifactsDir+"/") {
		return fmt.Errorf("KAFKA_OPTS: the javaagent %s is not an artifact in %s", jar, artifactsDir)
	}
	if ip, ok := strings.CutPrefix(host, "["); ok {
		if net.ParseIP(strings.TrimSuffix(ip, "]")) == nil {
			return fmt.Errorf("KAFKA_OPTS: %s is not an IPv6 address", host)
		}
	} else if err := ValidateHost(host); err != nil {
		return fmt.Errorf("KAFKA_OPTS: %w", err)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("KAFKA_OPTS: port %s is not 1 to 65535", port)
	}
	if err := managedFile(config, managedDir); err != nil {
		return fmt.Errorf("KAFKA_OPTS: the javaagent configuration %w", err)
	}
	return nil
}

// Log4jOptions are the KAFKA_LOG4J_OPTS prefixes of a configuration file: log4j2 for Kafka 4,
// log4j 1 for Kafka 3.
var Log4jOptions = []string{"-Dlog4j2.configurationFile=", "-Dlog4j.configuration=file:"}

// ValidateLog4jOpts allows KAFKA_LOG4J_OPTS that are empty or point Kafka at a logging
// configuration in the managed directory.
func ValidateLog4jOpts(opts, managedDir string) error {
	if opts == "" {
		return nil
	}
	for _, prefix := range Log4jOptions {
		if path, ok := strings.CutPrefix(opts, prefix); ok {
			if err := managedFile(path, managedDir); err != nil {
				return fmt.Errorf("KAFKA_LOG4J_OPTS: %w", err)
			}
			return nil
		}
	}
	return fmt.Errorf("KAFKA_LOG4J_OPTS %q: only a logging configuration in the managed directory is allowed", opts)
}

// SCRAM mechanisms that kafka-storage.sh format creates credentials for.
const (
	ScramSHA256 = "SCRAM-SHA-256"
	ScramSHA512 = "SCRAM-SHA-512"
)

// ValidateUser allows the names of SASL users that Brokerium writes into JAAS settings and SCRAM
// arguments: 1 to 64 letters, digits, '.', '_' and '-', starting with a letter or a digit.
func ValidateUser(name string) error {
	if !userRe.MatchString(name) {
		return fmt.Errorf("user name %q: use 1 to 64 letters, digits, '.', '_' and '-', starting with a letter or a digit", name)
	}
	return nil
}

// Lengths of the passwords of SASL users.
const (
	MinPasswordLength = 8
	MaxPasswordLength = 128
)

// ValidatePassword allows passwords that need no quoting in JAAS settings, server.properties and
// the SCRAM arguments of kafka-storage.sh: 8 to 128 printable ASCII characters other than space,
// '"', ',' and '\'.
func ValidatePassword(password string) error {
	if len(password) < MinPasswordLength || len(password) > MaxPasswordLength {
		return fmt.Errorf("passwords have %d to %d characters", MinPasswordLength, MaxPasswordLength)
	}
	for _, r := range password {
		if r <= ' ' || r > '~' || r == '"' || r == ',' || r == '\\' {
			return errors.New(`passwords consist of printable ASCII characters other than space, '"', ',' and '\'`)
		}
	}
	return nil
}

// ValidateScram checks a SCRAM credential of FormatStorage.
func ValidateScram(mechanism, name, password string) error {
	if mechanism != ScramSHA256 && mechanism != ScramSHA512 {
		return fmt.Errorf("SCRAM mechanism %q: use %s or %s", mechanism, ScramSHA256, ScramSHA512)
	}
	if err := ValidateUser(name); err != nil {
		return err
	}
	if err := ValidatePassword(password); err != nil {
		return fmt.Errorf("SCRAM user %s: %w", name, err)
	}
	return nil
}

// ValidateHeap allows only -Xms and -Xmx options separated by single spaces, for example
// "-Xms512m -Xmx512m".
func ValidateHeap(heap string) error {
	if heap == "" {
		return nil
	}
	for _, opt := range strings.Split(heap, " ") {
		if !heapRe.MatchString(opt) {
			return fmt.Errorf("heap option %q: only -Xms<size> and -Xmx<size> are allowed", opt)
		}
	}
	return nil
}
