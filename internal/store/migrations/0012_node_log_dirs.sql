-- SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

-- log_dirs are the data directories that log.dirs of a node lists when move-log-dirs chose them
-- among those its agent reports; empty renders every data directory the agent reports. A node
-- that leaves its cluster drops them.
ALTER TABLE nodes ADD COLUMN log_dirs TEXT[] NOT NULL DEFAULT '{}';
