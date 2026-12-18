// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strconv"

	"github.com/brokerium/brokerium/internal/api"
	"github.com/brokerium/brokerium/internal/kafkaconfig"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

// keyKafkaClusterID is the key of the problems of a cluster id of the operator's choice.
const keyKafkaClusterID = "kafkaClusterId"

// CheckConfiguration checks the configuration that the new cluster c starts with against the
// catalog of its Kafka version, like a change of a cluster whose nodes Brokerium runs: brokers are
// the node ids of its brokers and combined nodes.
func (s *Service) CheckConfiguration(c *store.Cluster, brokers []int32, cfg nodes.Configuration) (nodes.Configuration, error) {
	cat, _, err := releaseOf(c, nil)
	if err != nil {
		return nodes.Configuration{}, err
	}
	ids := make(map[int32]bool, len(brokers))
	for _, id := range brokers {
		ids[id] = true
	}
	chk := checker{catalog: cat, brokers: ids, defaults: nodes.Defaults(c), heaps: settingsHeaps(c)}
	checked, problems := chk.check(Desired{Cluster: cfg.Cluster, Brokers: cfg.Brokers, BrokerHeap: cfg.BrokerHeap,
		ControllerHeap: cfg.ControllerHeap})
	if len(problems) > 0 {
		return nodes.Configuration{}, &InvalidError{Problems: problems}
	}
	return nodes.Configuration{Cluster: checked.Cluster, Brokers: checked.Brokers, BrokerHeap: checked.BrokerHeap,
		ControllerHeap: checked.ControllerHeap}, nil
}

// CheckKafkaClusterID checks a Kafka cluster id of the operator's choice for the new cluster
// clusterID: the form of Kafka's ids, and no cluster or host that Brokerium knows has it already.
func (s *Service) CheckKafkaClusterID(ctx context.Context, clusterID, kafkaClusterID string) error {
	if err := validKafkaClusterID(kafkaClusterID); err != nil {
		return clusterIDProblem(err)
	}
	clusters, err := s.Store.ListClusters(ctx)
	if err != nil {
		return err
	}
	hosts, err := s.Store.ListNodes(ctx, "")
	if err != nil {
		return err
	}
	if err := knownKafkaClusterID(kafkaClusterID, clusterID, clusters, hosts); err != nil {
		return clusterIDProblem(err)
	}
	return nil
}

func clusterIDProblem(err error) error {
	return &InvalidError{Problems: []Problem{{Key: keyKafkaClusterID, Message: err.Error()}}}
}

var kafkaClusterIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{22}$`)

// validKafkaClusterID checks an id in the form Kafka gives clusters: Uuid.toString, 16 bytes in
// unpadded base64url, which kafka-storage format read with Uuid.fromString up to Kafka 3.8, and
// none of Uuid.RESERVED, the zero id and the id of the metadata topic.
func validKafkaClusterID(id string) error {
	if !kafkaClusterIDRe.MatchString(id) {
		return fmt.Errorf("the cluster id %q is not 22 characters of A-Z, a-z, 0-9, - and _, such as %s from kafka-storage random-uuid",
			id, nodes.RandomUUID())
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(id)
	if err != nil {
		return fmt.Errorf("the cluster id %s does not end the way Kafka writes 16 bytes: its last character is A, Q, g or w", id)
	}
	switch high, low := binary.BigEndian.Uint64(raw[:8]), binary.BigEndian.Uint64(raw[8:]); {
	case high == 0 && low == 0:
		return fmt.Errorf("the cluster id %s is the zero id, which Kafka reserves", id)
	case high == 0 && low == 1:
		return fmt.Errorf("the cluster id %s is reserved by Kafka for its metadata topic", id)
	}
	return nil
}

// knownKafkaClusterID refuses an id that a cluster Brokerium knows already has, other than the new
// cluster clusterID, or whose data a host keeps.
func knownKafkaClusterID(id, clusterID string, clusters []*store.Cluster, hosts []*store.Node) error {
	for _, c := range clusters {
		if c.ID == clusterID {
			continue
		}
		if settings, _ := c.Settings["kafkaClusterId"].(string); c.KafkaClusterID == id || settings == id {
			return fmt.Errorf("the cluster id %s is already the id of the cluster %s", id, c.Name)
		}
	}
	for _, n := range hosts {
		var status struct {
			Meta struct {
				ClusterID string `json:"clusterId"`
				Formatted bool   `json:"formatted"`
			} `json:"meta"`
		}
		if json.Unmarshal(n.Status, &status) == nil && status.Meta.Formatted && status.Meta.ClusterID == id {
			return fmt.Errorf("the host %s keeps data of the Kafka cluster %s; choose another id or clear its data directory", n.Name, id)
		}
	}
	return nil
}

// NewClusterView is the configuration that a new cluster starts with: every broker key of the
// catalog of its Kafka release with the defaults of Kafka and of Brokerium, in the sections of the
// Configuration tab.
type NewClusterView struct {
	Release      Release   `json:"release"`
	DefaultHeaps Heaps     `json:"defaultHeaps"`
	Sections     []Section `json:"sections"`
	Keys         []KeyView `json:"keys"`
}

var releaseRe = regexp.MustCompile(`^\d+\.\d+\.\d+$`)

func (h *handlers) newCluster(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	version, provider := q.Get("version"), q.Get("provider")
	brokers, err := strconv.Atoi(q.Get("brokers"))
	if q.Get("brokers") == "" {
		brokers, err = 3, nil
	}
	switch {
	case !releaseRe.MatchString(version):
		api.WriteError(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("version must be a Kafka release such as %s", nodes.DefaultKafkaVersion))
		return
	case provider != store.ProviderDocker && provider != store.ProviderAgent:
		api.WriteError(w, http.StatusBadRequest, "bad_request", "provider must be docker or agent")
		return
	case err != nil || brokers < 1:
		api.WriteError(w, http.StatusBadRequest, "bad_request", "brokers must be a whole number of at least 1")
		return
	}
	view, err := newClusterView(version, provider, brokers)
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, view)
}

// newClusterView describes the configuration of a cluster of a provider that Brokerium creates
// with a Kafka release and this many brokers and combined nodes.
func newClusterView(version, provider string, brokers int) (*NewClusterView, error) {
	cat, rel, err := releaseOf(&store.Cluster{Provider: provider, Settings: map[string]any{"kafkaVersion": version}}, nil)
	if err != nil {
		return nil, err
	}
	out := &NewClusterView{Release: rel, DefaultHeaps: defaultHeaps(provider), Keys: []KeyView{}}
	var sectionOf map[string]string
	out.Sections, sectionOf = sectionsOf(cat)
	defaults := nodes.NewClusterDefaults(provider, brokers)
	for _, key := range cat.Keys(kafkaconfig.Broker) {
		kv := KeyView{Key: key, Section: sectionOf[key.Name], Current: []Current{}}
		kv.Owned, _ = nodes.Owned(key.Name)
		if d, ok := defaults[key.Name]; ok {
			kv.Brokerium = &d
		}
		out.Keys = append(out.Keys, kv)
	}
	return out, nil
}
