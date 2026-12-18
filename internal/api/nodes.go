// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package api

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/agentgw"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/provider/strimzi"
	"github.com/brokerium/brokerium/internal/store"
)

const nodeNameRule = "1-63 letters, digits, '.', '_' and '-'"

// NodePooler lists the node pools of Strimzi clusters.
type NodePooler interface {
	NodePools(ctx context.Context, c *store.Cluster) ([]strimzi.NodePool, error)
}

// NodesAPI exposes agent nodes, join tokens and Strimzi node pools.
type NodesAPI struct {
	Gateway       *agentgw.Gateway
	Pools         NodePooler
	PublicURL     string
	AgentEndpoint string
	// Proxy and NoProxy go into the install command as HTTPS_PROXY and NO_PROXY.
	Proxy, NoProxy string
	// Transport of the install command. With insecure, agents dial InsecureEndpoint with the
	// TLS mode InsecureTLS (ADR 0017).
	Transport, InsecureEndpoint, InsecureTLS string
	// CertificateWarning is how long before expiry an agent certificate counts as expiring.
	CertificateWarning time.Duration
	srv                *Server
}

// Register adds the routes.
func (a *NodesAPI) Register(s *Server) {
	a.srv = s
	s.Route("GET /api/v1/clusters/{id}/node-pools", store.RoleViewer, a.handleNodePools)
	s.Route("GET /api/v1/nodes", store.RoleViewer, a.handleList)
	s.Route("POST /api/v1/join-tokens", store.RoleOperator, a.handleJoinToken)
	s.Route("PATCH /api/v1/nodes/{id}", store.RoleOperator, a.handleUpdate)
	s.Route("DELETE /api/v1/nodes/{id}", store.RoleOperator, a.handleDelete)
	s.mux.HandleFunc("GET /api/v1/agent/install.sh", a.handleInstallScript)
	s.mux.HandleFunc("GET /api/v1/agent/uninstall.sh", a.handleUninstallScript)
}

// NodeView is a node with its connection state.
type NodeView struct {
	*store.Node
	Connected bool `json:"connected"`
	// CertificateState of the agent certificate: ok, expiring (not renewed in time), expired or
	// empty when unknown.
	CertificateState string `json:"certificateState"`
}

func certificateState(n *store.Node, now time.Time, warning time.Duration) string {
	switch {
	case n.CertNotAfter == nil:
		return ""
	case !now.Before(*n.CertNotAfter):
		return "expired"
	case n.CertNotAfter.Sub(now) <= warning:
		return "expiring"
	default:
		return "ok"
	}
}

// NodePoolView is a Strimzi node pool as the dashboard shows it.
type NodePoolView struct {
	Name     string   `json:"name"`
	Roles    []string `json:"roles"`
	Replicas int32    `json:"replicas"`
	Ready    int32    `json:"readyReplicas"`
	NodeIDs  []int32  `json:"nodeIds"`
	Settled  bool     `json:"settled"`
}

func (a *NodesAPI) handleNodePools(w http.ResponseWriter, r *http.Request) {
	c, err := a.srv.Store.GetCluster(r.Context(), r.PathValue("id"))
	if err != nil {
		WriteStoreError(w, err)
		return
	}
	if c.Provider != store.ProviderStrimzi || a.Pools == nil {
		WriteJSON(w, http.StatusOK, map[string]any{"pools": []NodePoolView{}})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	pools, err := a.Pools.NodePools(ctx, c)
	if err != nil {
		WriteError(w, http.StatusBadGateway, "kubernetes_error", err.Error())
		return
	}
	out := make([]NodePoolView, 0, len(pools))
	for _, p := range pools {
		out = append(out, NodePoolView{Name: p.Metadata.Name, Roles: p.Spec.Roles, Replicas: p.Spec.Replicas,
			Ready: p.Status.Replicas, NodeIDs: p.Status.NodeIDs, Settled: p.Settled()})
	}
	WriteJSON(w, http.StatusOK, map[string]any{"pools": out})
}

func (a *NodesAPI) handleList(w http.ResponseWriter, r *http.Request) {
	nodes, err := a.srv.Store.ListNodes(r.Context(), r.URL.Query().Get("clusterId"))
	if err != nil {
		WriteStoreError(w, err)
		return
	}
	out := make([]NodeView, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, a.view(n))
	}
	WriteJSON(w, http.StatusOK, map[string]any{"nodes": out})
}

func (a *NodesAPI) view(n *store.Node) NodeView {
	return NodeView{Node: n, Connected: a.Gateway.Connected(n.ID), CertificateState: certificateState(n, time.Now(), a.CertificateWarning)}
}

// joinTokenRequest creates a join token for a new node, named nodeName or after the host name
// the agent reports, or for enrolling the existing node nodeId again. Paths are the Kafka
// directories that the install command gives the host, with the Enterprise feature configuration.
type joinTokenRequest struct {
	NodeName   string              `json:"nodeName"`
	ClusterID  *string             `json:"clusterId"`
	TTLMinutes int                 `json:"ttlMinutes"`
	NodeID     string              `json:"nodeId"`
	Paths      *agentcfg.HostPaths `json:"paths"`
}

func (req *joinTokenRequest) validate() error {
	if req.ClusterID != nil && *req.ClusterID == "" {
		req.ClusterID = nil
	}
	switch {
	case req.NodeID != "" && (req.NodeName != "" || req.ClusterID != nil):
		return errors.New("nodeId enrolls an existing node again, which keeps its name and cluster; leave nodeName and clusterId empty")
	case req.NodeName != "" && !agentgw.ValidNodeName(req.NodeName):
		return errors.New("nodeName must be " + nodeNameRule)
	}
	return nil
}

func (a *NodesAPI) handleJoinToken(w http.ResponseWriter, r *http.Request) {
	var req joinTokenRequest
	if !Decode(w, r, &req) {
		return
	}
	if err := req.validate(); err != nil {
		WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	var paths agentcfg.HostPaths
	if req.Paths != nil {
		paths = req.Paths.Clean()
	}
	if !paths.Empty() && !edition.Allows(edition.Configuration) {
		WriteError(w, http.StatusForbidden, "license_required", edition.LicenseRequired(edition.Configuration).Error())
		return
	}
	var host *store.Node
	if req.NodeID != "" {
		n, err := a.srv.Store.GetNode(r.Context(), req.NodeID)
		if err != nil {
			WriteStoreError(w, err)
			return
		}
		host = n
	}
	if !paths.Empty() {
		if err := agentcfg.AgentHost.Check(installedPaths(host, paths)); err != nil {
			WriteError(w, http.StatusBadRequest, "invalid_paths", err.Error())
			return
		}
	}
	tok := store.JoinToken{NodeName: req.NodeName, ClusterID: req.ClusterID, CreatedBy: UserFrom(r.Context()).Username}
	clusterID, target, detail := deref(req.ClusterID), req.NodeName, map[string]any{}
	if host != nil {
		tok.NodeID = &host.ID
		clusterID, target, detail["nodeId"] = deref(host.ClusterID), host.Name, host.ID
	}
	if !paths.Empty() {
		detail["paths"] = paths
	}
	ttl := time.Duration(req.TTLMinutes) * time.Minute
	if ttl <= 0 || ttl > 7*24*time.Hour {
		ttl = time.Hour
	}
	detail["ttlMinutes"] = int(ttl.Minutes())
	token, expires, err := a.Gateway.NewJoinToken(r.Context(), tok, ttl)
	a.srv.Audit(r, "node.join-token", clusterID, target, detail, err)
	if err != nil {
		WriteStoreError(w, err)
		return
	}
	WriteJSON(w, http.StatusCreated, map[string]any{"token": token, "expiresAt": expires, "command": a.installCommand(token, paths)})
}

// installedPaths are the directories that the install script uses on the host of node n, nil for
// a new host, when it runs with the directories of paths: it keeps those of the earlier install
// that paths leaves empty, which the agent reports.
func installedPaths(n *store.Node, paths agentcfg.HostPaths) agentcfg.HostPaths {
	var st struct {
		Paths *agentcfg.HostPaths `json:"paths"`
	}
	if n == nil || json.Unmarshal(n.Status, &st) != nil || st.Paths == nil {
		return paths
	}
	out := *st.Paths
	if len(paths.DataDirs) > 0 {
		out.DataDirs = paths.DataDirs
	}
	out.MetadataDir = cmp.Or(paths.MetadataDir, out.MetadataDir)
	out.LogDir = cmp.Or(paths.LogDir, out.LogDir)
	out.KafkaDir = cmp.Or(paths.KafkaDir, out.KafkaDir)
	return out
}

// nodeUpdate changes the name, advertised host or rack of a node; absent fields stay.
type nodeUpdate struct {
	Name           *string `json:"name,omitempty"`
	AdvertisedHost *string `json:"advertisedHost,omitempty"`
	Rack           *string `json:"rack,omitempty"`
}

func (u nodeUpdate) validate() error {
	switch {
	case u.Name == nil && u.AdvertisedHost == nil && u.Rack == nil:
		return errors.New("give name, advertisedHost or rack")
	case u.Name != nil && !agentgw.ValidNodeName(*u.Name):
		return errors.New("name must be " + nodeNameRule)
	}
	if u.AdvertisedHost != nil && *u.AdvertisedHost != "" {
		if err := agentcfg.ValidateHost(*u.AdvertisedHost); err != nil {
			return fmt.Errorf("advertisedHost: %w", err)
		}
	}
	if u.Rack != nil {
		return agentcfg.ValidateRack(*u.Rack)
	}
	return nil
}

// apply changes n; an empty advertised host goes back to the host name the agent reported. A
// node that runs Kafka keeps an advertised host that its listeners can advertise.
func (u nodeUpdate) apply(n *store.Node) error {
	if u.Name != nil {
		n.Name = *u.Name
	}
	if u.AdvertisedHost != nil {
		n.AdvertisedHost = cmp.Or(*u.AdvertisedHost, n.Hostname)
		if n.Role != "" {
			if err := agentcfg.ValidateHost(n.AdvertisedHost); err != nil {
				return fmt.Errorf("advertisedHost: the node runs Kafka and the host name its agent reported cannot be advertised: %w", err)
			}
		}
	}
	if u.Rack != nil {
		n.Rack = *u.Rack
	}
	return nil
}

func (a *NodesAPI) handleUpdate(w http.ResponseWriter, r *http.Request) {
	var req nodeUpdate
	if !Decode(w, r, &req) {
		return
	}
	if err := req.validate(); err != nil {
		WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	n, err := a.srv.Store.GetNode(r.Context(), r.PathValue("id"))
	if err != nil {
		WriteStoreError(w, err)
		return
	}
	if n.ClusterID != nil && ((req.Name != nil && *req.Name != n.Name) || req.AdvertisedHost != nil) {
		c, err := a.srv.Store.GetCluster(r.Context(), *n.ClusterID)
		if err == nil && c.Provider == store.ProviderDocker {
			WriteError(w, http.StatusBadRequest, "bad_request",
				"nodes of Docker clusters are named after their containers, which their listeners advertise")
			return
		}
	}
	before := n.Name
	if err := req.apply(n); err != nil {
		WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	err = a.srv.Store.UpdateNodeDetails(r.Context(), n)
	a.srv.Audit(r, "node.update", deref(n.ClusterID), before, req, err)
	switch {
	case errors.Is(err, store.ErrConflict):
		WriteError(w, http.StatusConflict, "conflict", fmt.Sprintf("a node named %s already exists", n.Name))
		return
	case err != nil:
		WriteStoreError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, a.view(n))
}

// installCommand is the command that installs the agent on a host with the Kafka directories of
// paths. sudo drops the proxy variables of the caller, so they are passed to curl and to the
// script explicitly. Directories are made of characters that need no quoting. Without a token
// the install script keeps the one of the earlier install.
func (a *NodesAPI) installCommand(token string, paths agentcfg.HostPaths) string {
	proxy := a.proxyVariables()
	vars := []string{"BROKERIUM_AGENT_SERVER=" + a.AgentEndpoint}
	if a.Transport == store.TransportInsecure {
		vars = []string{"BROKERIUM_AGENT_TRANSPORT=insecure", "BROKERIUM_AGENT_TLS=" + a.InsecureTLS,
			"BROKERIUM_AGENT_SERVER=" + a.InsecureEndpoint}
	}
	if token != "" {
		vars = append(vars, "BROKERIUM_AGENT_TOKEN="+token)
	}
	vars = append(vars, paths.Variables()...)
	return fmt.Sprintf("%scurl -fsSL %s/api/v1/agent/install.sh | sudo %s%s sh",
		proxy, strings.TrimRight(a.PublicURL, "/"), proxy, strings.Join(vars, " "))
}

// ReinstallCommand is the command that gives a host with an enrolled agent the Kafka directories
// of paths; it needs no join token.
func (a *NodesAPI) ReinstallCommand(paths agentcfg.HostPaths) string {
	return a.installCommand("", paths)
}

// uninstallCommand is the command that removes the agent from a host; its options follow "--".
// The script downloads nothing, so only curl needs the proxy.
func (a *NodesAPI) uninstallCommand() string {
	return fmt.Sprintf("%scurl -fsSL %s/api/v1/agent/uninstall.sh | sudo sh -s --", a.proxyVariables(),
		strings.TrimRight(a.PublicURL, "/"))
}

// proxyVariables sets HTTPS_PROXY and NO_PROXY for one command, or is empty without a proxy.
func (a *NodesAPI) proxyVariables() string {
	if a.Proxy == "" {
		return ""
	}
	proxy := "HTTPS_PROXY=" + shellQuote(a.Proxy) + " "
	if a.NoProxy != "" {
		proxy += "NO_PROXY=" + shellQuote(a.NoProxy) + " "
	}
	return proxy
}

// shellQuote quotes s for a POSIX shell.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func (a *NodesAPI) handleDelete(w http.ResponseWriter, r *http.Request) {
	n, err := deleteNode(r.Context(), a.srv.Store, a.Gateway, a.stillInCluster, r.PathValue("id"))
	var inUse *nodeInUseError
	switch {
	case errors.As(err, &inUse):
		WriteError(w, http.StatusConflict, "node_in_use", err.Error())
		return
	case n == nil:
		WriteStoreError(w, err)
		return
	}
	a.srv.Audit(r, "node.delete", deref(n.ClusterID), n.Name, nil, err)
	if err != nil {
		WriteStoreError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, map[string]string{"uninstallCommand": a.uninstallCommand()})
}

// nodeRecords is the part of the store that deleting a node uses.
type nodeRecords interface {
	GetNode(ctx context.Context, id string) (*store.Node, error)
	DeleteNode(ctx context.Context, id string) error
}

// sessionCloser ends the session of the agent of a deleted node.
type sessionCloser interface {
	NodeDeleted(nodeID string)
}

// memberCheck reports whether a cluster still knows Kafka node id.
type memberCheck func(ctx context.Context, clusterID string, id int32) (bool, error)

// nodeInUseError refuses to delete a node that runs a Kafka node of a cluster: the node would
// keep running Kafka for the cluster without anyone managing it.
type nodeInUseError struct{ reason string }

func (e *nodeInUseError) Error() string { return e.reason }

// deleteNode deletes the node id and ends the session of its agent. A node that runs a broker or
// a controller is decommissioned first, which stops Kafka on it and releases it from its
// cluster. Brokerium cannot decommission combined nodes; they are taken out of their cluster
// with the Kafka tools, and their node is deleted once the cluster no longer knows them. The
// node is nil when it cannot be read.
func deleteNode(ctx context.Context, nodes nodeRecords, sessions sessionCloser, inCluster memberCheck, id string) (*store.Node, error) {
	n, err := nodes.GetNode(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := deletable(ctx, n, inCluster); err != nil {
		return n, err
	}
	if err := nodes.DeleteNode(ctx, id); err != nil {
		return n, err
	}
	sessions.NodeDeleted(id)
	return n, nil
}

// deletable refuses a node that holds a Kafka role in a cluster, unless it is a combined node
// that the cluster no longer knows.
func deletable(ctx context.Context, n *store.Node, inCluster memberCheck) error {
	switch n.Role {
	case "":
		return nil
	case "broker":
		return &nodeInUseError{fmt.Sprintf("node %s runs %s of a cluster; decommission it first with drain-broker "+
			"(decommission) or replace-broker, which stop Kafka on the host and release it", n.Name, held(n))}
	case "controller":
		return &nodeInUseError{fmt.Sprintf("node %s runs %s of a cluster; decommission it first with remove-controller, "+
			"which stops Kafka on the host and releases it", n.Name, held(n))}
	}
	if n.ClusterID == nil || n.KafkaNodeID == nil {
		return &nodeInUseError{fmt.Sprintf("node %s runs %s, and its cluster cannot be asked about it", n.Name, held(n))}
	}
	known, err := inCluster(ctx, *n.ClusterID, *n.KafkaNodeID)
	switch {
	case err != nil:
		return &nodeInUseError{fmt.Sprintf("node %s runs %s; checking whether its cluster still has it failed: %v",
			n.Name, held(n), err)}
	case known:
		return &nodeInUseError{fmt.Sprintf("node %s runs %s, which its cluster still has as a broker, a voter or an observer; "+
			"Brokerium does not decommission combined nodes: take it out of the quorum, stop Kafka and unregister its broker "+
			"first (%s). A stopped node stays an observer for a few minutes", n.Name, held(n), combinedNodesGuide)}
	}
	return nil
}

// held names the Kafka node that node n runs, such as "broker 101" or "combined node 1".
func held(n *store.Node) string {
	role := n.Role
	if role == "combined" {
		role = "combined node"
	}
	if n.KafkaNodeID == nil {
		return role
	}
	return fmt.Sprintf("%s %d", role, *n.KafkaNodeID)
}

// combinedNodesGuide explains how combined nodes leave their cluster.
const combinedNodesGuide = "https://brokerium.kaufen/docs/guide/clusters/#combined-nodes"

// stillInCluster reports whether a cluster still knows Kafka node id: as a registered broker,
// fenced or not, or as a voter or an observer of the quorum, which every running node is.
func (a *NodesAPI) stillInCluster(ctx context.Context, clusterID string, id int32) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	client, _, err := a.srv.Clusters.Client(ctx, clusterID)
	if err != nil {
		return false, err
	}
	info, err := client.DescribeCluster(ctx, true)
	if err != nil {
		return false, err
	}
	for _, b := range info.Brokers {
		if b.NodeID == id {
			return true, nil
		}
	}
	q, err := client.DescribeQuorum(ctx)
	if err != nil {
		return false, err
	}
	_, voter := q.Voter(id)
	_, observer := q.Observer(id)
	return voter || observer, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func (a *NodesAPI) handleInstallScript(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/x-shellscript")
	_, _ = w.Write([]byte(installScript))
}
