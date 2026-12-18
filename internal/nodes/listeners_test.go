// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

// renderProperties renders the server.properties of a node of a cluster without security
// material, as clusters with the default listeners are.
func renderProperties(s Settings, docker bool, role, host string, dirs nodeDirs, id int32, rack, quorumKind, quorum string) map[string]string {
	props, _ := renderServer(nodeRender{settings: s, docker: docker, role: role, host: host, dirs: dirs, id: id, rack: rack,
		quorumKind: quorumKind, quorum: quorum})
	return props
}
