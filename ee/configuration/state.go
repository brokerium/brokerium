// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"context"
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// reported is what a broker reports about one key: the value it uses with its source, and the
// value at each level of its configuration.
type reported struct {
	Value  *string
	Source kmsg.ConfigSource
	// Broker is the dynamic value for the broker, Cluster the dynamic value for the whole cluster,
	// Static the value of server.properties when the broker started and Default the default of
	// Kafka.
	Broker, Cluster, Static, Default *string
}

// fallback is the value a broker uses without dynamic values: server.properties, else the default.
func (r reported) fallback() *string {
	if r.Static != nil {
		return r.Static
	}
	return r.Default
}

// state is the configuration the live brokers of a cluster report.
type state struct {
	brokers map[int32]map[string]reported
	// cluster holds the dynamic values for the whole cluster.
	cluster map[string]string
}

// readState describes the configuration of the live brokers and the dynamic values for the whole
// cluster.
func readState(ctx context.Context, adm *kadm.Client, alive []int32) (*state, error) {
	st := &state{brokers: map[int32]map[string]reported{}, cluster: map[string]string{}}
	if len(alive) == 0 {
		return st, nil
	}
	rcs, err := adm.DescribeBrokerConfigs(ctx, alive...)
	if err != nil {
		return nil, fmt.Errorf("describing the configuration of the brokers: %w", err)
	}
	for _, rc := range rcs {
		if rc.Err != nil {
			return nil, fmt.Errorf("describing the configuration of broker %s: %w", rc.Name, rc.Err)
		}
		id, err := strconv.ParseInt(rc.Name, 10, 32)
		if err != nil {
			continue
		}
		keys := make(map[string]reported, len(rc.Configs))
		for _, c := range rc.Configs {
			keys[c.Key] = levels(c)
		}
		st.brokers[int32(id)] = keys
	}
	defaults, err := adm.DescribeBrokerConfigs(ctx)
	if err != nil {
		return nil, fmt.Errorf("describing the dynamic configuration of the cluster: %w", err)
	}
	for _, rc := range defaults {
		if rc.Err != nil {
			return nil, fmt.Errorf("describing the dynamic configuration of the cluster: %w", rc.Err)
		}
		for _, c := range rc.Configs {
			if dynamic(c.Source) && c.Value != nil {
				st.cluster[c.Key] = *c.Value
			}
		}
	}
	return st, nil
}

// dynamic reports whether a source is a dynamic value of the broker resource.
func dynamic(source kmsg.ConfigSource) bool {
	return source == kmsg.ConfigSourceDynamicDefaultBrokerConfig || source == kmsg.ConfigSourceDynamicBrokerConfig
}

// levels reads the levels of a key from its synonyms, which Kafka lists from the highest
// precedence down. Synonyms of other names, such as log.retention.hours for log.retention.ms, do not
// count.
func levels(c kadm.Config) reported {
	r := reported{Value: c.Value, Source: c.Source}
	set := func(source kmsg.ConfigSource, value *string) {
		var level **string
		switch source {
		case kmsg.ConfigSourceDynamicBrokerConfig:
			level = &r.Broker
		case kmsg.ConfigSourceDynamicDefaultBrokerConfig:
			level = &r.Cluster
		case kmsg.ConfigSourceStaticBrokerConfig:
			level = &r.Static
		case kmsg.ConfigSourceDefaultConfig:
			level = &r.Default
		default:
			return
		}
		if *level == nil && value != nil {
			*level = value
		}
	}
	set(c.Source, c.Value)
	for _, syn := range c.Synonyms {
		if syn.Key == c.Key {
			set(syn.Source, syn.Value)
		}
	}
	return r
}
