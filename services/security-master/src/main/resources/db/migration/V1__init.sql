-- Security master schema (P01 "Security master: Postgres schema"; blueprint §5.6, §6.1).
-- Rules that must never break are enforced here by Postgres, not only in application code.
-- Every interval is half-open: [valid_from, valid_to); valid_to NULL means "still valid".

-- GiST indexes on plain equality columns (uuid, text) need btree_gist.
-- It is a trusted extension, so the database owner (role secmaster) may create it.
CREATE EXTENSION IF NOT EXISTS btree_gist;

-- One row per instrument: the permanent internal id and the row writers lock (FOR UPDATE).
CREATE TABLE security (
    security_id     uuid        PRIMARY KEY,
    status          text        NOT NULL CHECK (status IN ('PENDING', 'ACTIVE', 'DELISTED', 'MATURED', 'MERGED')),
    current_version int         NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);

-- SCD Type 2 attribute history: a change closes the open version and opens a new one.
CREATE TABLE security_version (
    security_id     uuid           NOT NULL REFERENCES security (security_id),
    version         int            NOT NULL,
    valid_from      date           NOT NULL,           -- business date the version takes effect
    valid_to        date,                              -- NULL = current version
    recorded_at     timestamptz    NOT NULL DEFAULT now(), -- knowledge time: when Tessera learned it
    name            text           NOT NULL,
    asset_class     text,
    security_type   text,
    currency        char(3),
    primary_mic     text,
    country_of_risk char(2),
    issuer_lei      char(20),
    lot_size        numeric(38, 10) NOT NULL DEFAULT 1,
    tick_size       numeric(38, 10) NOT NULL DEFAULT 0.01,
    PRIMARY KEY (security_id, version),
    CHECK (valid_to IS NULL OR valid_to > valid_from),
    -- No two versions of one security may overlap in time.
    EXCLUDE USING gist (security_id WITH =, daterange(valid_from, valid_to, '[)') WITH &&)
);
-- At most one open (current) version per security.
CREATE UNIQUE INDEX security_version_one_open ON security_version (security_id) WHERE valid_to IS NULL;

-- Identifier cross-reference with validity: every external name of a security, and when it applied.
CREATE TABLE security_xref (
    xref_id     bigserial PRIMARY KEY,
    security_id uuid      NOT NULL REFERENCES security (security_id),
    id_type     text      NOT NULL CHECK (id_type IN
                    ('ISIN', 'CUSIP', 'SEDOL', 'FIGI', 'COMPOSITE_FIGI', 'SHARE_CLASS_FIGI', 'TICKER')),
    id_value    text      NOT NULL,
    mic         text      NOT NULL DEFAULT '',   -- '' when the identifier is exchange-independent
    valid_from  date      NOT NULL,
    valid_to    date,
    source      text      NOT NULL,
    CHECK (valid_to IS NULL OR valid_to > valid_from),
    -- The same identifier can never map to two securities (or twice) over overlapping dates.
    EXCLUDE USING gist (id_type WITH =, id_value WITH =, mic WITH =,
                        daterange(valid_from, valid_to, '[)') WITH &&)
);
CREATE INDEX security_xref_by_security ON security_xref (security_id);

-- Every vendor value ever seen, winners and losers, for golden-source evaluation and audit.
CREATE TABLE attribute_observation (
    obs_id      bigserial   PRIMARY KEY,
    security_id uuid        NOT NULL REFERENCES security (security_id),
    attribute   text        NOT NULL,
    source      text        NOT NULL,
    value       text,
    as_of_date  date        NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(),
    is_winner   boolean     NOT NULL DEFAULT false
);
CREATE INDEX attribute_observation_by_attr ON attribute_observation (security_id, attribute);

-- Golden-source rules: for each attribute, a lower rank wins; rank 0 is a steward override.
CREATE TABLE source_rank (
    attribute text NOT NULL,
    source    text NOT NULL,
    rank      int  NOT NULL CHECK (rank >= 0),
    PRIMARY KEY (attribute, source)
);

-- Transactional outbox: written in the same transaction as the change; a relay publishes it
-- to Kafka (Session 2), so the database and the topic can never disagree.
CREATE TABLE outbox (
    id                bigserial   PRIMARY KEY,
    aggregate_id      uuid        NOT NULL,
    aggregate_version int         NOT NULL,
    event_type        text        NOT NULL,
    payload           jsonb       NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now(),
    published_at      timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Work queue for data stewards.
CREATE TABLE data_ops_task (
    task_id     uuid        PRIMARY KEY,
    security_id uuid        REFERENCES security (security_id),
    kind        text        NOT NULL CHECK (kind IN
                    ('NEW_PENDING', 'AMBIGUOUS_FIGI', 'ENRICHMENT_FAILED', 'BACKDATED_CHANGE')),
    payload     jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status      text        NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'DONE')),
    created_at  timestamptz NOT NULL DEFAULT now()
);
