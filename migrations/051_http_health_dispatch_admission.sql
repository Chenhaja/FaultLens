-- Existing receipts remain closed to new admission, including if begun later.
-- Only new receipts move from eligible to pending to admitted.
ALTER TABLE conversation_http_health_reservations
    ADD COLUMN dispatch_state text,
    ADD CONSTRAINT conversation_http_health_dispatch_state_check CHECK (
        dispatch_state IS NULL
        OR (dispatch_state = 'eligible' AND state IN ('reserved', 'stopped'))
        OR (dispatch_state IN ('pending', 'admitted') AND state IN ('started', 'unknown', 'completed'))
    );
