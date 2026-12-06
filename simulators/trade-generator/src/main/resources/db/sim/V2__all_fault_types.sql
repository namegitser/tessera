-- sim.fault_log covers all twelve blueprint faults (P05 deep dive §1; blueprint §3.6). Broker, price,
-- delivery and drift faults have no trade, so trade_id/event_id become optional; every row names its
-- simulator and target. Evaluations read through the sim_eval role (created by the Postgres init).

ALTER TABLE fault_log DROP CONSTRAINT IF EXISTS fault_log_fault_type_check;
ALTER TABLE fault_log ADD CONSTRAINT fault_log_fault_type_check CHECK (fault_type IN (
    'LATE_TRADE', 'AMENDED_TRADE', 'DUPLICATE_EVENT',
    'PB_QTY_MISMATCH', 'PB_PRICE_MISMATCH', 'PB_MISSING_POSITION', 'PB_SPLIT_NOT_APPLIED',
    'STALE_PRICE', 'FAT_FINGER_PRICE', 'FILE_MISSING_OR_LATE', 'SCHEMA_DRIFT', 'NOTICE_WRONG_ARITHMETIC'));

ALTER TABLE fault_log ALTER COLUMN trade_id DROP NOT NULL;
ALTER TABLE fault_log ALTER COLUMN event_id DROP NOT NULL;
ALTER TABLE fault_log ADD COLUMN IF NOT EXISTS simulator      text;  -- trade-generator, pb_alpha, ...
ALTER TABLE fault_log ADD COLUMN IF NOT EXISTS target_key     text;  -- e.g. account|security, counterparty
ALTER TABLE fault_log ADD COLUMN IF NOT EXISTS original_value text;  -- as text: exact decimals, never float
ALTER TABLE fault_log ADD COLUMN IF NOT EXISTS injected_value text;
UPDATE fault_log SET simulator = 'trade-generator', target_key = trade_id WHERE simulator IS NULL;
ALTER TABLE fault_log ALTER COLUMN simulator SET NOT NULL;
-- A trade fault still needs its trade: the old guarantee, kept for those three types.
ALTER TABLE fault_log ADD CONSTRAINT fault_log_trade_faults_have_trade CHECK (
    fault_type NOT IN ('LATE_TRADE', 'AMENDED_TRADE', 'DUPLICATE_EVENT') OR trade_id IS NOT NULL);

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'sim_eval') THEN
        GRANT USAGE ON SCHEMA sim TO sim_eval;
        GRANT SELECT ON fault_log TO sim_eval;
    END IF;
END
$$;
