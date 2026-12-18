// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

// Package kafkalog is the logging configuration of the Kafka nodes Brokerium manages (ADR 0027):
// the appenders and loggers of the default configuration of each Kafka line, rolled every hour,
// with rolled files deleted by count and age. Kafka 4 logs with log4j2, whose rollover deletes
// them; Kafka 3 logs with log4j 1 (reload4j), whose DailyRollingFileAppender never deletes a
// file, so the agent deletes them with Prune. The GC log keeps the rotation of the Kafka scripts.
package kafkalog

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Defaults of the limits.
const (
	DefaultMaxAge   = 7 * 24 * time.Hour
	DefaultMaxFiles = 100
)

// hourly is the date pattern of the rolled files of Kafka's default configuration.
const hourly = "yyyy-MM-dd-HH"

// Limits bound the rolled files of every log.
type Limits struct {
	// Rolled files older than MaxAge are deleted, and only the newest MaxFiles of each log stay.
	MaxAge   time.Duration
	MaxFiles int
	// DatePattern names the rolled files, a pattern of java.text.SimpleDateFormat made of
	// yyyy, MM, dd, HH, mm and ss separated by '-'; empty for hourly files. Tests roll every
	// second.
	DatePattern string
}

func (l Limits) datePattern() string {
	if l.DatePattern == "" {
		return hourly
	}
	return l.DatePattern
}

var datePatternRe = regexp.MustCompile(`^yyyy(-MM(-dd(-HH(-mm(-ss)?)?)?)?)?$`)

// Check validates the limits.
func (l Limits) Check() error {
	switch {
	case l.MaxAge < time.Second:
		return errors.New("logging: the maximum age must be at least a second")
	case l.MaxFiles < 1:
		return errors.New("logging: at least one rolled file must be kept")
	case !datePatternRe.MatchString(l.datePattern()):
		return fmt.Errorf("logging: unsupported date pattern %q", l.DatePattern)
	}
	return nil
}

// Log is a log file of Kafka with the appender that writes it: Appender in log4j2, Log4j1 in
// log4j 1.
type Log struct {
	Appender, Log4j1, File string
}

// Logs are the log files of the default configuration of Kafka; the root logger writes
// server.log.
var Logs = []Log{
	{"KafkaAppender", "kafkaAppender", "server.log"},
	{"StateChangeAppender", "stateChangeAppender", "state-change.log"},
	{"RequestAppender", "requestAppender", "kafka-request.log"},
	{"CleanerAppender", "cleanerAppender", "log-cleaner.log"},
	{"ControllerAppender", "controllerAppender", "controller.log"},
	{"AuthorizerAppender", "authorizerAppender", "kafka-authorizer.log"},
}

// logger sends a logger of Kafka to one of the Logs.
type logger struct {
	name, level, appender string
}

// Loggers of the default configuration of Kafka 4 that write to a log of their own. Kafka 4.0
// names the log cleaner kafka.log.LogCleaner, later releases its classes in
// org.apache.kafka.storage.internals.log.
var loggers4 = []logger{
	{"kafka.request.logger", "WARN", "RequestAppender"},
	{"kafka.network.RequestChannel$", "WARN", "RequestAppender"},
	{"org.apache.kafka.controller", "INFO", "ControllerAppender"},
	{"kafka.log.LogCleaner", "INFO", "CleanerAppender"},
	{"org.apache.kafka.storage.internals.log.LogCleaner", "INFO", "CleanerAppender"},
	{"org.apache.kafka.storage.internals.log.LogCleaner$CleanerThread", "INFO", "CleanerAppender"},
	{"org.apache.kafka.storage.internals.log.Cleaner", "INFO", "CleanerAppender"},
	{"state.change.logger", "INFO", "StateChangeAppender"},
	{"kafka.authorizer.logger", "INFO", "AuthorizerAppender"},
}

// Loggers of the default configuration of Kafka 3, which include the controller of ZooKeeper
// mode.
var loggers3 = []logger{
	{"kafka.request.logger", "WARN", "requestAppender"},
	{"kafka.network.RequestChannel$", "WARN", "requestAppender"},
	{"org.apache.kafka.controller", "INFO", "controllerAppender"},
	{"kafka.controller", "TRACE", "controllerAppender"},
	{"kafka.log.LogCleaner", "INFO", "cleanerAppender"},
	{"state.change.logger", "INFO", "stateChangeAppender"},
	{"kafka.authorizer.logger", "INFO", "authorizerAppender"},
}

const pattern = "[%d] %p %m (%c)%n"

// Major returns the major version of a Kafka release such as 4.4.0, 0 when it is not one.
func Major(version string) int {
	major, _, ok := strings.Cut(version, ".")
	n, err := strconv.Atoi(major)
	if !ok || err != nil || n < 0 {
		return 0
	}
	return n
}

// Supported reports whether releases of a major version get a configuration: Kafka 3 and later.
func Supported(major int) bool { return major >= 3 }

// FileName is the name of the configuration of a Kafka line: log4j2.yaml from Kafka 4 on,
// log4j.properties before.
func FileName(major int) string {
	if major >= 4 {
		return "log4j2.yaml"
	}
	return "log4j.properties"
}

// Option is the KAFKA_LOG4J_OPTS that makes a Kafka release of the major version read the
// configuration at path.
func Option(major int, path string) string {
	if major >= 4 {
		return "-Dlog4j2.configurationFile=" + path
	}
	return "-Dlog4j.configuration=file:" + path
}

// Config renders the configuration of a Kafka line.
func Config(major int, l Limits) ([]byte, error) {
	if err := l.Check(); err != nil {
		return nil, err
	}
	if !Supported(major) {
		return nil, fmt.Errorf("logging: Kafka %d is not supported", major)
	}
	if major >= 4 {
		return log4j2(l), nil
	}
	return log4j1(l), nil
}

// duration renders an age for IfLastModified: whole days, else seconds.
func duration(d time.Duration) string {
	if d%(24*time.Hour) == 0 {
		return fmt.Sprintf("%dd", d/(24*time.Hour))
	}
	return fmt.Sprintf("%ds", max(int64(d/time.Second), 1))
}

// age names a maximum age in the header of a configuration.
func age(d time.Duration) string {
	switch days := d / (24 * time.Hour); {
	case d%(24*time.Hour) != 0:
		return d.String()
	case days == 1:
		return "1 day"
	default:
		return fmt.Sprintf("%d days", days)
	}
}

func header(b *strings.Builder, l Limits) {
	fmt.Fprintf(b, "# Managed by brokerium-agent; changes are overwritten.\n"+
		"# The appenders and loggers of the default configuration of this Kafka line. Rolled files older\n"+
		"# than %s or beyond the newest %d of each log are deleted.\n", age(l.MaxAge), l.MaxFiles)
}

func log4j2(l Limits) []byte {
	var b strings.Builder
	header(&b, l)
	fmt.Fprintf(&b, `Configuration:
  Properties:
    Property:
      - name: "kafka.logs.dir"
        value: "."
      - name: "logPattern"
        value: %q
  Appenders:
    Console:
      name: STDOUT
      PatternLayout:
        pattern: "${logPattern}"
    RollingFile:
`, pattern)
	for _, lg := range Logs {
		fmt.Fprintf(&b, `      - name: %s
        fileName: "${sys:kafka.logs.dir}/%s"
        filePattern: "${sys:kafka.logs.dir}/%s.%%d{%s}"
        PatternLayout:
          pattern: "${logPattern}"
        TimeBasedTriggeringPolicy:
          modulate: true
          interval: 1
        DefaultRolloverStrategy:
          Delete:
            basePath: "${sys:kafka.logs.dir}"
            maxDepth: 1
            IfFileName:
              glob: "%s.*"
              IfAny:
                IfAccumulatedFileCount:
                  exceeds: %d
                IfLastModified:
                  age: %q
`, lg.Appender, lg.File, lg.File, l.datePattern(), lg.File, l.MaxFiles, duration(l.MaxAge))
	}
	b.WriteString(`  Loggers:
    Root:
      level: INFO
      AppenderRef:
        - ref: STDOUT
        - ref: KafkaAppender
    Logger:
      - name: kafka
        level: INFO
      - name: org.apache.kafka
        level: INFO
`)
	for _, lg := range loggers4 {
		fmt.Fprintf(&b, `      - name: %s
        level: %s
        additivity: false
        AppenderRef:
          ref: %s
`, lg.name, lg.level, lg.appender)
	}
	return []byte(b.String())
}

func log4j1(l Limits) []byte {
	var b strings.Builder
	header(&b, l)
	b.WriteString("# log4j 1 does not delete rolled files; brokerium-agent deletes them.\n")
	fmt.Fprintf(&b, `log4j.rootLogger=INFO, stdout, kafkaAppender

log4j.appender.stdout=org.apache.log4j.ConsoleAppender
log4j.appender.stdout.layout=org.apache.log4j.PatternLayout
log4j.appender.stdout.layout.ConversionPattern=%s
`, pattern)
	for _, lg := range Logs {
		fmt.Fprintf(&b, `
log4j.appender.%[1]s=org.apache.log4j.DailyRollingFileAppender
log4j.appender.%[1]s.DatePattern='.'%[2]s
log4j.appender.%[1]s.File=${kafka.logs.dir}/%[3]s
log4j.appender.%[1]s.layout=org.apache.log4j.PatternLayout
log4j.appender.%[1]s.layout.ConversionPattern=%[4]s
`, lg.Log4j1, l.datePattern(), lg.File, pattern)
	}
	b.WriteString(`
log4j.logger.org.apache.zookeeper=INFO
log4j.logger.kafka=INFO
log4j.logger.org.apache.kafka=INFO
`)
	for _, lg := range loggers3 {
		fmt.Fprintf(&b, "log4j.logger.%[1]s=%[2]s, %[3]s\nlog4j.additivity.%[1]s=false\n", lg.name, lg.level, lg.appender)
	}
	return []byte(b.String())
}

// rolledRe matches the suffix of rolled files: a date of the patterns of Limits.
var rolledRe = regexp.MustCompile(`^\d{4}(-\d{2}){0,5}$`)

// Prune deletes the rolled files of the Logs in dir that are older than the maximum age or
// beyond the newest files of their log, and returns their names. Other files stay.
func Prune(dir string, l Limits, now time.Time) ([]string, error) {
	if err := l.Check(); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	rolled := map[string][]fs.DirEntry{}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		for _, lg := range Logs {
			if suffix, ok := strings.CutPrefix(e.Name(), lg.File+"."); ok && rolledRe.MatchString(suffix) {
				rolled[lg.File] = append(rolled[lg.File], e)
			}
		}
	}
	var removed []string
	var errs []error
	for _, files := range rolled {
		// The dates sort like the times they name: newest first.
		sort.Slice(files, func(i, j int) bool { return files[i].Name() > files[j].Name() })
		for i, e := range files {
			info, err := e.Info()
			if err != nil {
				continue
			}
			if i < l.MaxFiles && now.Sub(info.ModTime()) < l.MaxAge {
				continue
			}
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil && !errors.Is(err, fs.ErrNotExist) {
				errs = append(errs, err)
				continue
			}
			removed = append(removed, e.Name())
		}
	}
	sort.Strings(removed)
	return removed, errors.Join(errs...)
}
