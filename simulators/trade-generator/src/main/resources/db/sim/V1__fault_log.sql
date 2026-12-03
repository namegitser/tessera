-- sim.fault_log (P01 "Fault log"; blueprint §3.6). Ground truth for evaluations: every fault the
-- generator injected. The platform never reads it, enforced by permissions, not discipline.

CREATE TABLE fault_log (
    fault_id      uuid        PRIMARY KEY,   -- name-based: (master seed, date, type, trade): re-runs are no-ops
    run_id        text        NOT NULL,
    business_date date        NOT NULL,      -- trade date the fault belongs to
    fault_type    text        NOT NULL CHECK (fault_type IN ('LATE_TRADE', 'AMENDED_TRADE', 'DUPLICATE_EVENT')),
    source        text        NOT NULL,
    trade_id      text        NOT NULL,
    event_id      uuid        NOT NULL,
    details       jsonb       NOT NULL,
    injected_at   timestamptz NOT NULL DEFAULT now() -- wall clock of injection (the only one in the generator)
);

-- Design addition: only the database owner may even connect. PUBLIC (every role, including the
-- platform's) loses CONNECT and TEMP on this database, so a misconfigured service cannot read it.
DO $$
BEGIN
    EXECUTE format('REVOKE CONNECT, TEMPORARY ON DATABASE %I FROM PUBLIC', current_database());
END
$$;
