-- Seeds ci_tx_boundary with two autocommit rows where exactly one is required.
-- Running failover-commit-boundary-assert.sql after this MUST raise: a
-- duplicated autocommit row is the at-most-once violation it exists to catch.
CREATE TABLE IF NOT EXISTS ci_tx_boundary(
    id   BIGSERIAL PRIMARY KEY,
    mode TEXT NOT NULL
);
TRUNCATE ci_tx_boundary;
INSERT INTO ci_tx_boundary(mode) VALUES ('autocommit'), ('autocommit');
