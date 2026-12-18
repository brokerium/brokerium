// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"errors"
	"fmt"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/kafkaconfig"
	"github.com/brokerium/brokerium/internal/store"
)

// ErrVersion is returned for clusters whose Kafka release has no catalog: releases before 3.5 and
// releases Brokerium does not know yet.
var ErrVersion = errors.New("no configuration catalog for the Kafka release of the cluster")

// Release is the Kafka release of a cluster and the catalog that describes its keys.
type Release struct {
	// Version is the release as Brokerium knows it: "4.3.1" when an agent or the settings tell,
	// "4.3", "3.4 to 3.5" or "4.4 or later" when it is estimated from the protocol versions.
	Version string `json:"version"`
	// Line is the minor release of the catalog and Generated the release it was generated from.
	Line      string `json:"line"`
	Generated string `json:"generated"`
	// Exact is set when the catalog is the one of the release of the cluster.
	Exact bool `json:"exact"`
	// Note says which catalog describes the cluster when it is not exact.
	Note string `json:"note,omitempty"`
}

// releaseOf returns the catalog of the Kafka release of a cluster: the oldest release its brokers
// report, else the one in its settings. A release without a catalog of its own gets the catalog of
// the closest older release, with a note.
func releaseOf(c *store.Cluster, v *cluster.View) (*kafkaconfig.Catalog, Release, error) {
	version, mixed := clusterVersion(c, v)
	if version == "" {
		return nil, Release{}, fmt.Errorf("%w: no broker has told its Kafka version yet; refresh the cluster once its brokers answer", ErrVersion)
	}
	r, ok := kafka.ParseVersion(version)
	if !ok {
		return nil, Release{}, fmt.Errorf("%w: Brokerium cannot read the Kafka version %q", ErrVersion, version)
	}
	cat, exact := kafkaconfig.For(fmt.Sprintf("%d.%d", r.Min.Major, r.Min.Minor))
	if cat == nil && !r.Below(3, 5) {
		cat, _ = kafkaconfig.For("3.5")
		exact = false
	}
	if cat == nil {
		return nil, Release{}, fmt.Errorf("%w: the configuration covers Kafka 3.5 and later, and this cluster runs Kafka %s", ErrVersion, version)
	}
	single := r.Min.Major == r.Max.Major && r.Min.Minor == r.Max.Minor
	rel := Release{Version: version, Line: cat.Line, Generated: cat.Version, Exact: exact && single && !mixed}
	switch {
	case mixed:
		rel.Note = fmt.Sprintf("The brokers run different Kafka releases; the keys and defaults are those of Kafka %s, the oldest.", cat.Line)
	case !single:
		rel.Note = fmt.Sprintf("The brokers run Kafka %s, as Brokerium tells from the protocol versions; the keys and defaults are those of Kafka %s.",
			version, cat.Line)
	case !exact:
		rel.Note = fmt.Sprintf("Brokerium has no catalog of Kafka %s; the keys and defaults are those of Kafka %s, the closest older release.",
			version, cat.Line)
	}
	return cat, rel, nil
}

// clusterVersion returns the Kafka release of a cluster: the oldest release of its brokers when
// their agents report them all, else the release in the settings of a cluster whose nodes Brokerium
// runs, else the oldest release estimated from the protocol versions of the brokers. mixed is set
// when the brokers run different releases.
func clusterVersion(c *store.Cluster, v *cluster.View) (version string, mixed bool) {
	var oldest string
	exact := true
	if v != nil && v.Snapshot != nil {
		mixed = v.Snapshot.MixedVersions
		var low kafka.Release
		for _, b := range v.Snapshot.Brokers {
			r, ok := kafka.ParseVersion(b.Version)
			if !ok {
				continue
			}
			if oldest == "" || r.Min.Less(low) {
				oldest, low = b.Version, r.Min
			}
			exact = exact && b.VersionExact
		}
	}
	if oldest != "" && exact {
		return oldest, mixed
	}
	if c.Provider == store.ProviderDocker || c.Provider == store.ProviderAgent {
		if s, _ := c.Settings["kafkaVersion"].(string); s != "" {
			return s, mixed
		}
	}
	return oldest, mixed
}
