"""Hybrid document search: BM25 (Elasticsearch) + vectors (pgvector), fused by RRF (P11 §5)."""

import re

LOAN_ID = re.compile(r"\bLN-[A-Z]+-\d+\b")  # facility ids, e.g. LN-PCRD-021
