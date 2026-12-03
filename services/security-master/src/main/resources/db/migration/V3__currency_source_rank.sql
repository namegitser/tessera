-- Currency becomes a ranked attribute (P01 S3A: steward activation supplies it; OpenFIGI and
-- N-PORT can report it). New migration, never an edit of V2 (services/AGENTS.md).
INSERT INTO source_rank (attribute, source, rank) VALUES
    ('currency', 'MANUAL',   0),
    ('currency', 'OPENFIGI', 1),
    ('currency', 'NPORT',    2);
