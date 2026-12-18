// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

// Package brokerdefaults implements the cluster-wide broker configuration of Brokerium
// Enterprise: the dynamic values of the default broker resource, which every broker uses unless
// it has a value of its own.
package brokerdefaults

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/brokerium/brokerium/internal/kafka"
)

// clusterDefaultSource is the config source of the cluster-wide values.
var clusterDefaultSource = kmsg.ConfigSourceDynamicDefaultBrokerConfig.String()

// Entry is a key of the cluster-wide configuration; sensitive entries carry no value.
type Entry struct {
	Name      string `json:"name"`
	Value     string `json:"value"`
	Source    string `json:"source"`
	Sensitive bool   `json:"sensitive"`
}

// Defaults lists the keys that brokers change without a restart. Keys with a cluster-wide value
// have the source DYNAMIC_DEFAULT_BROKER_CONFIG; the others show the value that Broker uses
// without one: its static configuration or the default of Kafka.
type Defaults struct {
	Broker  int32   `json:"broker"`
	Configs []Entry `json:"configs"`
}

// Change sets and deletes cluster-wide values. Kafka validates the change first; a dry run stops
// after the validation.
type Change struct {
	Set    map[string]string `json:"set"`
	Delete []string          `json:"delete"`
	DryRun bool              `json:"dryRun"`
}

// KeyChange is the change of one key. From and To are the cluster-wide values before and after
// the change, null without one; the values of sensitive keys are empty.
type KeyChange struct {
	Name      string  `json:"name"`
	From      *string `json:"from"`
	To        *string `json:"to"`
	Sensitive bool    `json:"sensitive,omitempty"`
	// Unknown marks keys that the broker does not list. Kafka stores them, but only Kafka itself
	// or a plugin that reads them gives them an effect.
	Unknown bool `json:"unknown,omitempty"`
}

// ChangeResult describes a validated or applied change.
type ChangeResult struct {
	Changes []KeyChange `json:"changes"`
	DryRun  bool        `json:"dryRun"`
}

// ErrBadChange is returned for changes that do not say clearly what to change.
var ErrBadChange = errors.New("invalid change")

// ReadOnlyError is returned for keys that brokers read only when they start.
type ReadOnlyError struct {
	Keys []string
}

func (e *ReadOnlyError) Error() string {
	return fmt.Sprintf("read-only keys: %s; brokers read them from their configuration file when they start, "+
		"so change them there and restart the brokers", strings.Join(e.Keys, ", "))
}

// refusal is an error of Kafka with the message of the broker, which says more than the code.
type refusal struct {
	err     error
	message string
}

func (e *refusal) Error() string {
	if e.message == "" {
		return e.err.Error()
	}
	return e.message
}

func (e *refusal) Unwrap() error { return e.err }

// described is the configuration of the default broker resource and of one broker.
type described struct {
	defaults []kmsg.DescribeConfigsResponseResourceConfig
	broker   []kmsg.DescribeConfigsResponseResourceConfig
}

// describe reads the default broker resource and the configuration of a broker in one request to
// that broker.
func describe(ctx context.Context, cl *kafka.Client, broker int32) (*described, error) {
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.IncludeSynonyms = true
	for _, name := range []string{"", strconv.Itoa(int(broker))} {
		r := kmsg.NewDescribeConfigsRequestResource()
		r.ResourceType = kmsg.ConfigResourceTypeBroker
		r.ResourceName = name
		req.Resources = append(req.Resources, r)
	}
	resp, err := req.RequestWith(ctx, cl.KGO.Broker(int(broker)))
	if err != nil {
		return nil, err
	}
	d := &described{}
	for _, r := range resp.Resources {
		if err := kerr.ErrorForCode(r.ErrorCode); err != nil {
			return nil, &refusal{err: err, message: deref(r.ErrorMessage)}
		}
		if r.ResourceName == "" {
			d.defaults = r.Configs
		} else {
			d.broker = r.Configs
		}
	}
	return d, nil
}

// clusterDefaults returns the keys with a cluster-wide value.
func (d *described) clusterDefaults() map[string]kmsg.DescribeConfigsResponseResourceConfig {
	out := map[string]kmsg.DescribeConfigsResponseResourceConfig{}
	for _, c := range d.defaults {
		if c.Source == kmsg.ConfigSourceDynamicDefaultBrokerConfig {
			out[c.Name] = c
		}
	}
	return out
}

// entries lists the keys that are not read-only: the cluster-wide values and, for the other keys,
// the value that the broker uses below a value of its own.
func (d *described) entries() []Entry {
	out := map[string]Entry{}
	for _, c := range d.broker {
		if c.ReadOnly {
			continue
		}
		e := Entry{Name: c.Name, Source: c.Source.String(), Value: deref(c.Value), Sensitive: c.IsSensitive}
		if c.Source == kmsg.ConfigSourceDynamicBrokerConfig {
			e.Source, e.Value = kmsg.ConfigSourceDefaultConfig.String(), ""
			for _, s := range c.ConfigSynonyms {
				if s.Source != kmsg.ConfigSourceDynamicBrokerConfig {
					e.Source, e.Value = s.Source.String(), deref(s.Value)
					break
				}
			}
		}
		out[c.Name] = e
	}
	for name, c := range d.clusterDefaults() {
		out[name] = Entry{Name: name, Value: deref(c.Value), Source: clusterDefaultSource, Sensitive: c.IsSensitive}
	}
	entries := make([]Entry, 0, len(out))
	for _, name := range slices.Sorted(maps.Keys(out)) {
		e := out[name]
		if e.Sensitive {
			e.Value = ""
		}
		entries = append(entries, e)
	}
	return entries
}

// Describe returns the keys that brokers change without a restart, read from a live broker.
func Describe(ctx context.Context, cl *kafka.Client, broker int32) (*Defaults, error) {
	d, err := describe(ctx, cl, broker)
	if err != nil {
		return nil, err
	}
	return &Defaults{Broker: broker, Configs: d.entries()}, nil
}

func (ch Change) check() error {
	if len(ch.Set) == 0 && len(ch.Delete) == 0 {
		return fmt.Errorf("%w: set or delete at least one key", ErrBadChange)
	}
	for name := range ch.Set {
		if name == "" || name != strings.TrimSpace(name) {
			return fmt.Errorf("%w: key %q is empty or has spaces around it", ErrBadChange, name)
		}
	}
	deleted := map[string]bool{}
	for _, name := range ch.Delete {
		if name == "" || name != strings.TrimSpace(name) {
			return fmt.Errorf("%w: key %q is empty or has spaces around it", ErrBadChange, name)
		}
		if _, set := ch.Set[name]; set {
			return fmt.Errorf("%w: %s is both set and deleted", ErrBadChange, name)
		}
		if deleted[name] {
			return fmt.Errorf("%w: %s is deleted twice", ErrBadChange, name)
		}
		deleted[name] = true
	}
	return nil
}

// secretLike reports whether a key that the broker does not list probably holds a secret.
func secretLike(name string) bool {
	return strings.Contains(name, "password") || strings.HasSuffix(name, "jaas.config")
}

// Apply validates a change of the cluster-wide values with Kafka and makes it unless it is a dry
// run. Keys that the broker reports as read-only are refused before Kafka sees them.
func Apply(ctx context.Context, cl *kafka.Client, broker int32, ch Change) (*ChangeResult, error) {
	if err := ch.check(); err != nil {
		return nil, err
	}
	d, err := describe(ctx, cl, broker)
	if err != nil {
		return nil, err
	}
	known := map[string]kmsg.DescribeConfigsResponseResourceConfig{}
	for _, c := range d.broker {
		known[c.Name] = c
	}
	var readOnly []string
	for name := range ch.Set {
		if known[name].ReadOnly {
			readOnly = append(readOnly, name)
		}
	}
	if len(readOnly) > 0 {
		slices.Sort(readOnly)
		return nil, &ReadOnlyError{Keys: readOnly}
	}
	current := d.clusterDefaults()
	res := &ChangeResult{DryRun: ch.DryRun, Changes: []KeyChange{}}
	var alters []kadm.AlterConfig
	change := func(name string, to *string) {
		c, listed := known[name]
		kc := KeyChange{Name: name, To: to, Sensitive: c.IsSensitive || current[name].IsSensitive || (!listed && secretLike(name)),
			Unknown: !listed}
		if cur, ok := current[name]; ok {
			from := deref(cur.Value)
			kc.From = &from
		}
		if kc.Sensitive {
			kc.From, kc.To = masked(kc.From), masked(kc.To)
		}
		res.Changes = append(res.Changes, kc)
	}
	for _, name := range slices.Sorted(maps.Keys(ch.Set)) {
		value := ch.Set[name]
		alters = append(alters, kadm.AlterConfig{Op: kadm.SetConfig, Name: name, Value: &value})
		change(name, &value)
	}
	deleted := slices.Clone(ch.Delete)
	slices.Sort(deleted)
	for _, name := range deleted {
		alters = append(alters, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: name})
		change(name, nil)
	}
	if err := Alter(ctx, cl.Adm, alters, true); err != nil {
		return nil, err
	}
	if ch.DryRun {
		return res, nil
	}
	if err := Alter(ctx, cl.Adm, alters, false); err != nil {
		return nil, err
	}
	return res, nil
}

// Alter sends IncrementalAlterConfigs for the default broker resource or, given brokers, for each
// of them; validateOnly lets Kafka check the change without making it. A refusal carries the
// message of Kafka.
func Alter(ctx context.Context, adm *kadm.Client, alters []kadm.AlterConfig, validateOnly bool, brokers ...int32) error {
	var (
		resps kadm.AlterConfigsResponses
		err   error
	)
	if validateOnly {
		resps, err = adm.ValidateAlterBrokerConfigs(ctx, alters, brokers...)
	} else {
		resps, err = adm.AlterBrokerConfigs(ctx, alters, brokers...)
	}
	if err != nil {
		return err
	}
	for _, r := range resps {
		if r.Err != nil {
			return &refusal{err: r.Err, message: r.ErrMessage}
		}
	}
	return nil
}

// masked hides a value but keeps whether there is one.
func masked(v *string) *string {
	if v == nil {
		return nil
	}
	hidden := ""
	return &hidden
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
