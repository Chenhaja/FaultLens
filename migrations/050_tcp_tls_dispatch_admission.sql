-- NULL keeps pre-fence receipts closed to new admission, even if begun later.
-- New receipts progress from eligible (reserved) to pending (begun) to admitted.
ALTER TABLE conversation_tcp_tls_reservations
    ADD COLUMN dispatch_state text,
    ADD CONSTRAINT conversation_tcp_tls_dispatch_state_check CHECK (
        dispatch_state IS NULL
        OR (dispatch_state = 'eligible' AND state IN ('reserved', 'stopped'))
        OR (dispatch_state IN ('pending', 'admitted') AND state IN ('started', 'unknown', 'completed'))
    );
