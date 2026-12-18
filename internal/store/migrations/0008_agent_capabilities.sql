-- SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

-- Agents announce what they support and the X25519 key that the server seals payloads for in the
-- hello of every session (ADR 0027); agents before 0.5.0 announce neither. host_facts are the
-- host facts of the latest status that carried them, which agents send about every five minutes.
ALTER TABLE nodes
    ADD COLUMN capabilities    TEXT[] NOT NULL DEFAULT '{}',
    ADD COLUMN seal_public_key BYTEA,
    ADD COLUMN host_facts      JSONB;
