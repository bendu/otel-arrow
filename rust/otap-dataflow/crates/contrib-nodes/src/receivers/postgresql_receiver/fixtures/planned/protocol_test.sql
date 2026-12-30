-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

\set ON_ERROR_STOP on
BEGIN;
SET LOCAL plpgsql.check_asserts = on;
SET LOCAL TIME ZONE 'America/New_York';
-- Run only against an empty, isolated fixture. Roll back all fixture changes.
-- Scenario: A frozen sparse window straddles a tied cut and gains later rows.
-- Guarantees: Exact disjoint coverage, isolation of later rows, and ACK-gated advancement across planner and executor failover.
DO $$
DECLARE
    src constant text := 'test-window';
    initial constant text := '2026-01-01T00:00:00Z';
    planner bigint;
    successor bigint;
    first_task record;
    second_task record;
    resumed record;
    ev record;
    rev bigint := 0;
BEGIN
    PERFORM otel_plan.bootstrap(src, initial::timestamptz, -1);
    PERFORM otel_plan.append_events(initial::timestamptz, -1, 1);
    PERFORM otel_plan.append_events(initial::timestamptz, 0, 1);
    PERFORM otel_plan.append_events('2026-01-01T00:00:02Z', 1, 7);
    SELECT * INTO STRICT planner FROM otel_plan.step(src,'fp','planner',initial,-1,NULL);
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.step(src,'fp','standby',initial,-1,NULL));
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.step(src,'fp','planner',initial,-1,planner+1));
    PERFORM otel_plan.append_events('2026-01-01T00:00:04Z', 8, 2);
    SELECT * INTO STRICT first_task FROM otel_plan.claim(src,'fp','one',initial,-1);
    SELECT * INTO STRICT second_task FROM otel_plan.claim(src,'fp','two',initial,-1);
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.claim(src,'fp','one',initial,-1));
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.claim(src,'fp','three',initial,-1));
    ASSERT (first_task.cursor_ts, first_task.cursor_tie) = ('2026-01-01T00:00:00.000000Z', -1);
    ASSERT (first_task.high_ts, first_task.high_tie) =
        ('2026-01-01T00:00:01.999999Z', 9223372036854775807::bigint);
    ASSERT (first_task.high_ts, first_task.high_tie) = (second_task.cursor_ts, second_task.cursor_tie);
    ASSERT (second_task.high_ts, second_task.high_tie) = ('2026-01-01T00:00:04.000000Z', 7);
    ASSERT (SELECT array_agg(e.event_id ORDER BY e.event_id)
        FROM otel_plan.task t JOIN public.events e
        ON (e.event_ts, e.event_id) > (t.low_ts, t.low_tie)
        AND (e.event_ts, e.event_id) <= (t.high_ts, t.high_tie)
        WHERE t.id = src) = ARRAY[0,1,2,3,4,5,6,7]::bigint[];

    ASSERT NOT otel_plan.finish_task(src,'one',first_task.generation,0);
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.ack_task(src,'one',first_task.generation,0,initial,-1));
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.ack_task(src,'one',first_task.generation,0,second_task.high_ts,7));
    ASSERT (SELECT * FROM otel_plan.ack_task(src,'one',first_task.generation,0,initial,0)) = 1;
    ASSERT NOT otel_plan.finish_task(src,'one',first_task.generation,0);
    ASSERT otel_plan.finish_task(src,'one',first_task.generation,1);
    PERFORM otel_plan.step(src,'fp','planner',initial,-1,planner);
    ASSERT (SELECT revision FROM otel_lease.source WHERE id = src) = 0;

    -- Simulate one acknowledged page and one delivered but unacknowledged
    -- page by advancing only the first key. Inject expiry without wall waits.
    ASSERT (SELECT * FROM otel_plan.ack_task(src,'two',second_task.generation,0,'2026-01-01T00:00:02Z',1)) = 1;
    UPDATE otel_plan.task SET expires_at = '-infinity' WHERE id = src AND slot = 2;
    UPDATE otel_lease.source SET expires_at = '-infinity' WHERE id = src;
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.step(src,'fp','planner',initial,-1,planner));
    SELECT * INTO STRICT successor FROM otel_plan.step(src,'fp','new-planner',initial,-1,NULL);
    ASSERT successor > planner;
    ASSERT (SELECT plan_no FROM otel_plan.state WHERE id = src) = 1;
    SELECT * INTO STRICT resumed FROM otel_plan.claim(src,'fp','new-worker',initial,-1);
    ASSERT resumed.generation > second_task.generation AND resumed.revision = 1;
    ASSERT (resumed.cursor_ts, resumed.cursor_tie) = ('2026-01-01T00:00:02.000000Z', 1);
    ASSERT (resumed.high_ts, resumed.high_tie) = (second_task.high_ts, second_task.high_tie);
    ASSERT NOT otel_plan.renew_task(src,'two',second_task.generation);
    ASSERT NOT otel_plan.release_task(src,'two',second_task.generation);
    ASSERT NOT otel_plan.finish_task(src,'two',second_task.generation,1);
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.ack_task(src,'two',second_task.generation,1,resumed.high_ts,7));

    rev := resumed.revision;
    FOR ev IN SELECT event_ts, event_id FROM public.events
        WHERE (event_ts, event_id) > (resumed.cursor_ts::timestamptz, resumed.cursor_tie)
          AND (event_ts, event_id) <= (resumed.high_ts::timestamptz, resumed.high_tie)
        ORDER BY event_ts, event_id
    LOOP
        SELECT * INTO STRICT rev FROM otel_plan.ack_task(
            src,'new-worker',resumed.generation,rev,otel_plan.ts_text(ev.event_ts),ev.event_id
        );
    END LOOP;
    ASSERT rev = 7;
    ASSERT otel_plan.finish_task(src,'new-worker',resumed.generation,rev);
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.step(src,'fp','planner',initial,-1,planner));
    PERFORM otel_plan.step(src,'fp','new-planner',initial,-1,successor);
    ASSERT (SELECT revision FROM otel_lease.source WHERE id = src) = 1;
    ASSERT (SELECT plan_no IS NULL AND (cursor_ts, cursor_tie) = ('2026-01-01T00:00:04Z', 7)
            FROM otel_plan.state WHERE id = src);
    ASSERT NOT EXISTS (SELECT FROM otel_plan.task WHERE id = src);

    PERFORM otel_plan.step(src,'fp','new-planner',initial,-1,successor);
    ASSERT (SELECT task_count = 1 AND high_tie = 9 FROM otel_plan.state WHERE id = src);
    ASSERT (SELECT (low_ts, low_tie) = ('2026-01-01T00:00:04Z', 7)
            FROM otel_plan.task WHERE id = src);

    BEGIN
        PERFORM otel_plan.append_events('2026-01-01T00:00:04Z', 7, 1);
        RAISE EXCEPTION 'fixture admitted a late insert';
    EXCEPTION WHEN raise_exception THEN
        ASSERT SQLERRM = 'fixture append must advance the sealed frontier';
    END;
END;
$$;

-- Scenario: An existing source is started in the other mode, or with a different query identity.
-- Guarantees: Neither startup can obtain a generation or overwrite the reserved mode.
DO $$
BEGIN
    BEGIN
        PERFORM otel_lease.acquire('test-window','fp','leased');
        RAISE EXCEPTION 'leased acquired planned source';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    BEGIN
        PERFORM otel_plan.claim('test-window','wrong-fp','worker','2026-01-01T00:00:00Z',-1);
        RAISE EXCEPTION 'wrong fingerprint acquired planned source';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    PERFORM otel_lease.acquire('test-leased','fp','leased');
    BEGIN
        PERFORM otel_plan.claim('test-leased','fp','worker','2026-01-01T00:00:00Z',-1);
        RAISE EXCEPTION 'planned acquired leased source';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
END;
$$;

-- Scenario: More rows are available than a single plan can freeze.
-- Guarantees: The first 4096 exact keys are included, and the next key stays outside the manifest.
DO $$
DECLARE
    src constant text := 'test-window-cap';
    initial constant text := '2026-01-01T00:00:04Z';
BEGIN
    PERFORM otel_plan.append_events('2026-01-02T00:00:00Z', 10, 4097);
    PERFORM otel_plan.bootstrap(src, initial::timestamptz, 9);
    PERFORM otel_plan.step(src,'fp','planner',initial,9,NULL);
    ASSERT (SELECT high_tie FROM otel_plan.state WHERE id = src) = 4105;
    ASSERT (SELECT count(*) FROM otel_plan.task t JOIN public.events e
        ON (e.event_ts, e.event_id) > (t.low_ts, t.low_tie)
        AND (e.event_ts, e.event_id) <= (t.high_ts, t.high_tie)
        WHERE t.id = src) = 4096;
END;
$$;

-- Scenario: An idle refresh, lagged rows, and a changing advisory membership view.
-- Guarantees: Cadence and lag gate new windows, fan-out is immutable, and advisory
-- balancing can briefly defer acquisition but cannot prevent fallback claims.
DO $$
DECLARE
    src constant text := 'test-planning-settings';
    anchor timestamptz := date_trunc('second', statement_timestamp());
    low_ts timestamptz := anchor - interval '180 seconds';
    old_ts timestamptz := anchor - interval '120 seconds';
    low text := otel_plan.ts_text(low_ts);
    planner bigint;
    picked record;
BEGIN
    PERFORM otel_plan.append_events(old_ts, 4107, 1);
    PERFORM otel_plan.append_events(anchor - interval '20 seconds', 4108, 1);
    PERFORM otel_plan.bootstrap(src,low_ts,4106);
    SELECT * INTO STRICT planner FROM otel_plan.step(src,'fp','planner',low,4106,NULL,4,60000,false);
    ASSERT (SELECT plan_no IS NULL FROM otel_plan.state WHERE id = src);
    PERFORM otel_plan.step(src,'fp','planner',low,4106,planner,4,60000,true);
    ASSERT (SELECT task_count = 4 AND (high_ts, high_tie) = (old_ts, 4107)
            FROM otel_plan.state WHERE id = src);
    PERFORM otel_plan.step(src,'fp','planner',low,4106,planner,2,0,true);
    ASSERT (SELECT task_count = 4 AND high_tie = 4107 FROM otel_plan.state WHERE id = src);

    SELECT * INTO STRICT picked FROM otel_plan.claim(src,'fp','first',low,4106,4);
    ASSERT otel_plan.finish_task(src,'first',picked.generation,0);
    UPDATE otel_plan.task SET done_at = 'infinity' WHERE id = src AND holder = 'first';
    ASSERT NOT EXISTS (SELECT * FROM otel_plan.claim(src,'fp','first',low,4106,4));
    SELECT * INTO STRICT picked FROM otel_plan.claim(src,'fp','first',low,4106,NULL);
    ASSERT otel_plan.finish_task(src,'first',picked.generation,0);
    UPDATE otel_plan.task SET done_at = '-infinity' WHERE id = src AND holder = 'first';
    SELECT * INTO STRICT picked FROM otel_plan.claim(src,'fp','first',low,4106,4);
    ASSERT picked.revision = 0;
END;
$$;
ROLLBACK;
