-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

\set ON_ERROR_STOP on
SET plpgsql.check_asserts = on;
-- Scenario: Separate PostgreSQL sessions claim concurrently and attempt to renew during a task ACK.
-- Guarantees: The contender cannot bypass either lock, and takeover reads the cursor committed under the task lock.
-- Use a fresh disposable database server. This test commits its own fixture.
SELECT count(*) = 0 AS empty_fixture FROM public.events \gset
\if :empty_fixture
\else
    \echo race_test.sql requires an unseeded fixture
    SELECT 1 / 0;
\endif
CREATE EXTENSION dblink;
SELECT dblink_connect('contender', 'dbname=' || current_database());
SELECT dblink_exec('contender', 'SET lock_timeout = 500');
SELECT otel_plan.append_events('2026-01-01T00:00:00Z', 1, 13);
SELECT otel_plan.bootstrap('test-race','2025-12-31T23:59:59Z',0);
SELECT * FROM otel_plan.step('test-race','fp','planner','2025-12-31T23:59:59Z',0,NULL);

BEGIN;
SELECT generation AS old_generation FROM otel_plan.claim(
    'test-race','fp','first','2025-12-31T23:59:59Z',0
) \gset
DO $$
BEGIN
    PERFORM * FROM dblink('contender', $remote$
        SELECT generation FROM otel_plan.claim('test-race','fp','second','2025-12-31T23:59:59Z',0)
    $remote$) AS claim(generation bigint);
    RAISE EXCEPTION 'claim bypassed the manifest lock';
EXCEPTION WHEN lock_not_available THEN NULL;
END;
$$;
COMMIT;
SELECT * FROM dblink('contender', $remote$
    SELECT generation FROM otel_plan.claim('test-race','fp','second','2025-12-31T23:59:59Z',0)
$remote$) AS claim(generation bigint);

BEGIN;
SELECT * FROM otel_plan.ack_task('test-race','first',:old_generation,0,'2026-01-01T00:00:00Z',1);
DO $$
DECLARE
    old_generation bigint;
BEGIN
    ASSERT (SELECT holder FROM otel_plan.task WHERE id = 'test-race' AND slot = 2) = 'second';
    SELECT generation INTO STRICT old_generation FROM otel_plan.task
    WHERE id = 'test-race' AND slot = 1;
    PERFORM * FROM dblink('contender', format(
        'SELECT otel_plan.renew_task(%L,%L,%s)', 'test-race','first',old_generation
    )) AS renewal(renewed boolean);
    RAISE EXCEPTION 'renewal bypassed the ACK lock';
EXCEPTION WHEN lock_not_available THEN NULL;
END;
$$;
UPDATE otel_plan.task SET expires_at = '-infinity' WHERE id = 'test-race' AND slot = 1;
COMMIT;

DO $$
DECLARE
    successor record;
    old_generation bigint;
BEGIN
    SELECT generation INTO STRICT old_generation FROM otel_plan.task
    WHERE id = 'test-race' AND slot = 1;
    SELECT * INTO STRICT successor FROM dblink('contender', $remote$
        SELECT generation, revision, cursor_tie FROM otel_plan.claim(
            'test-race','fp','replacement','2025-12-31T23:59:59Z',0
        )
    $remote$) AS claim(generation bigint, revision bigint, cursor_tie bigint);
    ASSERT successor.generation > old_generation;
    ASSERT (successor.revision, successor.cursor_tie) = (1, 1);
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.ack_task(
        'test-race','first',old_generation,1,'2026-01-01T00:00:00Z',2
    ));
END;
$$;
SELECT dblink_disconnect('contender');
