-- Golden-source ranking (P01 deep dive §3). Lower rank wins; 0 = data steward override (MANUAL).
-- Seeded by migration so that changing a rule is a reviewed change, not a hand edit.
INSERT INTO source_rank (attribute, source, rank) VALUES
    ('name',            'MANUAL',   0),
    ('name',            'SEC',      1),
    ('name',            'OPENFIGI', 2),
    ('name',            'NPORT',    3),
    ('security_type',   'MANUAL',   0),
    ('security_type',   'OPENFIGI', 1),
    ('security_type',   'NPORT',    2),
    ('country_of_risk', 'MANUAL',   0),
    ('country_of_risk', 'NPORT',    1),
    ('primary_mic',     'MANUAL',   0),
    ('primary_mic',     'OPENFIGI', 1),
    ('primary_mic',     'SEC',      2);
