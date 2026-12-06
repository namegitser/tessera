-- ops.price_review_queue (P06 step 11; blueprint §7.4 "reasonableness failures go to a review
-- queue"): one row per (date, security, check) that a WARN check flagged. The NAV pack lists
-- PENDING items; Phase 08 adds the anomaly score and Phase 10's console the decisions. Re-running
-- a gate does not duplicate an item (primary key + ON CONFLICT DO NOTHING).
CREATE TABLE IF NOT EXISTS ops.price_review_queue (
  business_date DATE NOT NULL,
  security_id   TEXT NOT NULL,
  check_name    TEXT NOT NULL,
  status        TEXT NOT NULL DEFAULT 'PENDING'
                CHECK (status IN ('PENDING', 'CONFIRMED', 'OVERRIDDEN')),
  dq_result_id  TEXT NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (business_date, security_id, check_name)
);
