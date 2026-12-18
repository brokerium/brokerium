-- SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

-- Listeners and security of the clusters Brokerium creates (ADR 0026). The listeners themselves
-- are part of the cluster settings.

-- The Kafka CA of the installation issues the certificates of Kafka listeners; it is apart from
-- the agent CA in certificate_authority. Its key is sealed with the secret key of the server.
CREATE TABLE kafka_certificate_authority (
    id             INT PRIMARY KEY CHECK (id = 1),
    cert_pem       TEXT NOT NULL,
    key_ciphertext BYTEA NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The CA certificates the listeners of a cluster trust and offer to clients, and, sealed, the
-- passwords of its SASL users and the key of an operator CA.
CREATE TABLE cluster_security (
    cluster_id  TEXT PRIMARY KEY REFERENCES clusters (id) ON DELETE CASCADE,
    ca_cert_pem TEXT NOT NULL DEFAULT '',
    secrets     BYTEA,
    updated_by  TEXT NOT NULL DEFAULT '',
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The certificate of the listeners of a node and its sealed key: issued by Brokerium, which renews
-- it, or uploaded by the operator. reload_pending marks a renewed certificate that the node has
-- not loaded yet.
CREATE TABLE node_certificates (
    node_id        TEXT PRIMARY KEY REFERENCES nodes (id) ON DELETE CASCADE,
    cluster_id     TEXT NOT NULL REFERENCES clusters (id) ON DELETE CASCADE,
    cert_pem       TEXT NOT NULL,
    key_ciphertext BYTEA NOT NULL,
    not_after      TIMESTAMPTZ NOT NULL,
    uploaded       BOOLEAN NOT NULL DEFAULT false,
    reload_pending BOOLEAN NOT NULL DEFAULT false,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX node_certificates_cluster ON node_certificates (cluster_id);
