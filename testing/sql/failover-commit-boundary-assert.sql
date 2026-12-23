DO $$
DECLARE
    autocommit_rows INT;
    txn_rows        INT;
BEGIN
    SELECT COUNT(*) INTO autocommit_rows
        FROM ci_tx_boundary WHERE mode = 'autocommit';
    SELECT COUNT(*) INTO txn_rows
        FROM ci_tx_boundary WHERE mode = 'txn';

    IF autocommit_rows <> 1 THEN
        RAISE EXCEPTION 'autocommit row count mismatch: %', autocommit_rows;
    END IF;
    -- The leader died before this transaction asked to commit (S1).
    IF txn_rows <> 0 THEN
        RAISE EXCEPTION 'an open transaction was committed by the failover: % rows', txn_rows;
    END IF;
END $$;
