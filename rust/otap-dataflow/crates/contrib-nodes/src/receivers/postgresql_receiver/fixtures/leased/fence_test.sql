-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

-- Scenario: An ACK is delayed beyond its owner's expiry and successor takeover.
-- Guarantees: Expired renewals and ACKs, stale releases, wrong revisions and
-- mismatched configurations cannot change ownership or replay position.
\set ON_ERROR_STOP on
BEGIN;
DO $$
DECLARE
    claimed record;
    source_key text := 'sql-fence-test';
BEGIN
    SELECT * INTO STRICT claimed FROM otel_lease.acquire(source_key, 'config', 'old');
    IF claimed.generation <> 1 OR claimed.revision <> 0 OR claimed.cursor_data IS NOT NULL THEN
        RAISE EXCEPTION 'unexpected initial state: %', claimed;
    END IF;
    IF EXISTS (SELECT FROM otel_lease.acquire(source_key, 'config', 'new')) THEN
        RAISE EXCEPTION 'standby acquired an active row';
    END IF;
    IF (SELECT r FROM otel_lease.commit_cursor(source_key,'old',1,0,'first') r)
        IS DISTINCT FROM 1::bigint THEN
        RAISE EXCEPTION 'authorized cursor did not commit';
    END IF;
    UPDATE otel_lease.source SET expires_at = '-infinity' WHERE id = source_key;
    IF otel_lease.renew(source_key,'old',1)
        OR EXISTS (SELECT FROM otel_lease.commit_cursor(source_key,'old',1,1,'expired')) THEN
        RAISE EXCEPTION 'expired authority was accepted before takeover';
    END IF;
    SELECT * INTO STRICT claimed FROM otel_lease.acquire(source_key, 'config', 'new');
    IF claimed.generation <> 2 OR claimed.revision <> 1
        OR claimed.cursor_data IS DISTINCT FROM 'first' THEN
        RAISE EXCEPTION 'unexpected takeover state: %', claimed;
    END IF;
    IF otel_lease.release(source_key,'old',1)
        OR otel_lease.renew(source_key,'old',1)
        OR EXISTS (SELECT FROM otel_lease.commit_cursor(source_key,'old',1,1,'stale'))
        OR EXISTS (SELECT FROM otel_lease.commit_cursor(source_key,'new',2,0,'wrong revision')) THEN
        RAISE EXCEPTION 'stale operation was accepted';
    END IF;
    IF (SELECT r FROM otel_lease.commit_cursor(source_key,'new',2,1,'second') r)
        IS DISTINCT FROM 2::bigint THEN
        RAISE EXCEPTION 'successor could not commit';
    END IF;
    IF NOT otel_lease.renew(source_key,'new',2)
        OR NOT otel_lease.release(source_key,'new',2) THEN
        RAISE EXCEPTION 'current owner could not renew or release';
    END IF;
    BEGIN
        PERFORM otel_lease.acquire(source_key, 'different', 'new');
        RAISE EXCEPTION 'fingerprint mismatch was accepted';
    EXCEPTION WHEN invalid_parameter_value THEN
        NULL;
    END;
END;
$$;
ROLLBACK;

-- Scenario: An ACK transaction holds the source row when a standby tries to acquire it.
-- Guarantees: Takeover cannot bypass the in-flight commit and resumes its durable cursor.
BEGIN;
CREATE EXTENSION dblink;
SELECT dblink_connect('standby', 'dbname=' || current_database());
SELECT * FROM dblink('standby',
    $$SELECT * FROM otel_lease.acquire('sql-serialization-test','config','old')$$
) AS claim(generation bigint, revision bigint, cursor_data text);
SELECT dblink_exec('standby',
    $$UPDATE otel_lease.source SET expires_at = 'infinity' WHERE id = 'sql-serialization-test'$$
);
SELECT dblink_exec('standby', 'SET lock_timeout = 200');
SELECT * FROM otel_lease.commit_cursor('sql-serialization-test','old',1,0,'locked');
DO $$
BEGIN
    PERFORM * FROM dblink('standby',
        $remote$SELECT * FROM otel_lease.acquire('sql-serialization-test','config','new')$remote$
    ) AS claim(generation bigint, revision bigint, cursor_data text);
    RAISE EXCEPTION 'takeover did not wait for ACK transaction';
EXCEPTION WHEN lock_not_available THEN
    NULL;
END;
$$;
COMMIT;

DO $$
DECLARE
    claimed record;
BEGIN
    IF NOT otel_lease.release('sql-serialization-test','old',1) THEN
        RAISE EXCEPTION 'authority could not be released';
    END IF;
    SELECT * INTO STRICT claimed FROM otel_lease.acquire('sql-serialization-test','config','new');
    IF claimed.generation <> 2 OR claimed.revision <> 1 OR claimed.cursor_data <> 'locked' THEN
        RAISE EXCEPTION 'takeover did not read the serialized ACK: %', claimed;
    END IF;
END;
$$;
SELECT dblink_disconnect('standby');
DROP EXTENSION dblink;
DELETE FROM otel_lease.source WHERE id = 'sql-serialization-test';
