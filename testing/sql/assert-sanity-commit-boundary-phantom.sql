-- Seeds ci_tx_boundary with the row of a transaction nobody committed, beside
-- the one autocommit row that belongs there. Running
-- failover-commit-boundary-assert.sql after this MUST raise.
TRUNCATE ci_tx_boundary;
INSERT INTO ci_tx_boundary(mode) VALUES ('autocommit'), ('txn');
