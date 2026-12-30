-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

BEGIN;
CREATE SCHEMA otel_plan;
CREATE SEQUENCE otel_plan.task_generation;

CREATE TABLE public.events (
    event_ts timestamptz NOT NULL CHECK (event_ts >= '2000-01-01Z' AND event_ts < '2100-01-01Z'),
    event_id bigint NOT NULL,
    actor text NOT NULL,
    PRIMARY KEY (event_ts, event_id)
);

CREATE TABLE otel_plan.frontier (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    ts timestamptz NOT NULL,
    tie bigint NOT NULL
);
INSERT INTO otel_plan.frontier(ts, tie) VALUES ('2000-01-01Z', '-9223372036854775808');

-- Only the fixture owner can write. Concurrent appends serialize here; rows
-- and the sealed frontier become visible in the same commit, in key order.
CREATE FUNCTION otel_plan.append_events(p_start timestamptz, p_first bigint, p_count integer)
RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    head otel_plan.frontier;
BEGIN
    SELECT * INTO STRICT head FROM otel_plan.frontier FOR UPDATE;
    IF p_count NOT BETWEEN 1 AND 1000000 OR (p_start, p_first) <= (head.ts, head.tie) THEN
        RAISE EXCEPTION 'fixture append must advance the sealed frontier';
    END IF;
    INSERT INTO public.events
    SELECT p_start + (n / 3) * interval '1 second', p_first + n, 'synthetic'
    FROM generate_series(0, p_count - 1) AS n;
    UPDATE otel_plan.frontier
    SET ts = p_start + ((p_count - 1) / 3) * interval '1 second',
        tie = p_first + (p_count - 1);
END;
$$;

CREATE TABLE otel_plan.state (
    id text PRIMARY KEY REFERENCES otel_lease.source(id),
    initial_ts timestamptz NOT NULL,
    initial_tie bigint NOT NULL,
    cursor_ts timestamptz NOT NULL,
    cursor_tie bigint NOT NULL,
    plan_no bigint,
    high_ts timestamptz,
    high_tie bigint,
    task_count integer CHECK (task_count BETWEEN 1 AND 64),
    CHECK ((plan_no IS NULL AND high_ts IS NULL AND high_tie IS NULL AND task_count IS NULL)
        OR (plan_no IS NOT NULL AND high_ts IS NOT NULL AND high_tie IS NOT NULL
            AND task_count IS NOT NULL))
);

CREATE TABLE otel_plan.task (
    id text NOT NULL REFERENCES otel_plan.state(id),
    plan_no bigint NOT NULL,
    slot integer NOT NULL CHECK (slot BETWEEN 1 AND 64),
    low_ts timestamptz NOT NULL,
    low_tie bigint NOT NULL,
    high_ts timestamptz NOT NULL,
    high_tie bigint NOT NULL,
    cursor_ts timestamptz NOT NULL,
    cursor_tie bigint NOT NULL,
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    holder text,
    generation bigint UNIQUE,
    expires_at timestamptz NOT NULL DEFAULT '-infinity',
    done boolean NOT NULL DEFAULT false,
    done_at timestamptz,
    PRIMARY KEY (id, plan_no, slot),
    CHECK ((low_ts, low_tie) < (high_ts, high_tie)),
    CHECK ((low_ts, low_tie) <= (cursor_ts, cursor_tie)
       AND (cursor_ts, cursor_tie) <= (high_ts, high_tie))
);

-- Explicit, owner-only reservation of the same identity used by leased-single.
-- An empty fingerprint is bindable once, only on this reserved planned row.
CREATE FUNCTION otel_plan.bootstrap(p_id text, p_ts timestamptz, p_tie bigint)
RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO otel_lease.source(id, fingerprint, mode) VALUES (p_id, '', 'planned');
    INSERT INTO otel_plan.state(id, initial_ts, initial_tie, cursor_ts, cursor_tie)
    VALUES (p_id, p_ts, p_tie, p_ts, p_tie);
END;
$$;

CREATE FUNCTION otel_plan.lock_source(p_id text, p_fp text, p_ts text, p_tie bigint)
RETURNS otel_lease.source
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    held otel_lease.source;
BEGIN
    SELECT * INTO held FROM otel_lease.source WHERE id = p_id FOR UPDATE;
    IF NOT FOUND OR held.mode <> 'planned' OR p_fp IS NULL OR p_fp = ''
        OR held.fingerprint NOT IN ('', p_fp) OR NOT EXISTS (
            SELECT 1 FROM otel_plan.state
            WHERE id = p_id AND (initial_ts, initial_tie) = (p_ts::timestamptz, p_tie)
        ) THEN
        RAISE EXCEPTION 'planned source not bootstrapped or identity mismatch' USING ERRCODE = '22023';
    END IF;
    IF held.fingerprint = '' THEN
        UPDATE otel_lease.source SET fingerprint = p_fp WHERE id = p_id;
    END IF;
    RETURN held;
END;
$$;

CREATE FUNCTION otel_plan.ts_text(p_ts timestamptz)
RETURNS text LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
    SELECT to_char(p_ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
$$;

-- Only the Kubernetes candidate calls step. The PG row lock, not the
-- Kubernetes observation, fences lease acquisition, manifest and advancement.
CREATE FUNCTION otel_plan.step(
    p_id text, p_fp text, p_holder text, p_initial text, p_initial_tie bigint, p_generation bigint,
    p_tasks integer DEFAULT 2, p_lag_ms bigint DEFAULT 0, p_allow_create boolean DEFAULT true
)
RETURNS SETOF bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE
    held otel_lease.source;
    state otel_plan.state;
    hi record;
    next_plan bigint;
    actual_tasks integer;
BEGIN
    IF p_tasks IS NULL OR p_tasks NOT BETWEEN 1 AND 64
        OR p_lag_ms IS NULL OR p_lag_ms NOT BETWEEN 0 AND 86400000 THEN
        RAISE EXCEPTION 'invalid plan limits' USING ERRCODE = '22023';
    END IF;
    held := otel_plan.lock_source(p_id, p_fp, p_initial, p_initial_tie);
    IF p_generation IS NULL AND held.expires_at <= clock_timestamp() THEN
        held.generation := held.generation + 1;
    ELSIF p_generation IS NULL OR held.holder IS DISTINCT FROM p_holder
        OR held.generation <> p_generation OR held.expires_at <= clock_timestamp() THEN
        RETURN;
    END IF;
    UPDATE otel_lease.source
    SET holder = p_holder, generation = held.generation, expires_at = clock_timestamp() + interval '12 seconds'
    WHERE id = p_id;

    SELECT * INTO STRICT state FROM otel_plan.state WHERE id = p_id;
    IF state.plan_no IS NOT NULL THEN
        IF (SELECT count(*) = state.task_count AND bool_and(done)
            FROM otel_plan.task WHERE id = p_id AND plan_no = state.plan_no) THEN
            UPDATE otel_plan.state
            SET cursor_ts = high_ts, cursor_tie = high_tie,
                plan_no = NULL, high_ts = NULL, high_tie = NULL, task_count = NULL
            WHERE id = p_id;
            UPDATE otel_lease.source SET revision = state.plan_no,
                cursor_data = json_build_object(
                    'timestamp', otel_plan.ts_text(state.high_ts), 'tie_breaker', state.high_tie
                )::text
            WHERE id = p_id;
            DELETE FROM otel_plan.task WHERE id = p_id AND plan_no = state.plan_no;
        END IF;
        RETURN NEXT held.generation;
        RETURN;
    END IF;
    IF NOT p_allow_create THEN
        RETURN NEXT held.generation;
        RETURN;
    END IF;

    -- Freeze at most 4096 eligible rows. Later fixture commits can only add
    -- keys beyond the sealed frontier, including when timestamps are tied.
    SELECT * INTO hi FROM (
        SELECT e.event_ts, e.event_id
        FROM public.events e CROSS JOIN otel_plan.frontier f
        WHERE (e.event_ts, e.event_id) > (state.cursor_ts, state.cursor_tie)
          AND (e.event_ts, e.event_id) <= (f.ts, f.tie)
          AND e.event_ts <= statement_timestamp() - p_lag_ms * interval '1 millisecond'
        ORDER BY e.event_ts, e.event_id LIMIT 4096
    ) AS bounded ORDER BY event_ts DESC, event_id DESC LIMIT 1;
    IF NOT FOUND THEN
        RETURN NEXT held.generation;
        RETURN;
    END IF;

    next_plan := held.revision + 1;
    -- "(ts,id) <= (cut - 1us, MAX)" is exactly "ts < cut"; the
    -- next slice includes every tie at cut. Do split math in integer ticks.
    WITH cuts AS (
        SELECT DISTINCT state.cursor_ts + interval '1 microsecond' *
            (floor(extract(epoch FROM (hi.event_ts - state.cursor_ts)) * 1000000 * i / p_tasks) - 1)
            AS edge
        FROM generate_series(1, p_tasks - 1) AS i
    ), endpoints(ts, tie) AS (
        SELECT state.cursor_ts, state.cursor_tie
        UNION ALL
        SELECT edge, 9223372036854775807::bigint FROM cuts
        WHERE edge >= state.cursor_ts AND edge < hi.event_ts - interval '1 microsecond'
            AND (edge, 9223372036854775807::bigint) > (state.cursor_ts, state.cursor_tie)
        UNION ALL
        SELECT hi.event_ts, hi.event_id
    ), slices AS (
        SELECT row_number() OVER ordered AS slot, ts, tie,
            lead(ts) OVER ordered AS upper_ts, lead(tie) OVER ordered AS upper_tie
        FROM endpoints WINDOW ordered AS (ORDER BY ts, tie)
    )
    INSERT INTO otel_plan.task(id, plan_no, slot, low_ts, low_tie, high_ts, high_tie, cursor_ts, cursor_tie)
        SELECT p_id, next_plan, slot, ts, tie, upper_ts, upper_tie, ts, tie
        FROM slices WHERE upper_ts IS NOT NULL;
    GET DIAGNOSTICS actual_tasks = ROW_COUNT;
    UPDATE otel_plan.state SET plan_no = next_plan, high_ts = hi.event_ts, high_tie = hi.event_id,
        task_count = actual_tasks
    WHERE id = p_id;
    RETURN NEXT held.generation;
END;
$$;

CREATE FUNCTION otel_plan.claim(
    p_id text, p_fp text, p_holder text, p_initial text, p_initial_tie bigint, p_members integer DEFAULT NULL
)
RETURNS TABLE(generation bigint, revision bigint, cursor_ts text, cursor_tie bigint, high_ts text, high_tie bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE
    picked otel_plan.task;
BEGIN
    PERFORM otel_plan.lock_source(p_id, p_fp, p_initial, p_initial_tie);
    -- A lost claim response must not let one incarnation hoard both tasks.
    IF EXISTS (SELECT 1 FROM otel_plan.task t WHERE t.id = p_id AND t.holder = p_holder
               AND NOT t.done AND t.expires_at > clock_timestamp()) THEN
        RETURN;
    END IF;
    -- Advisory only: after reaching the fair share, allow a short head start
    -- for peers. Stale/disabled membership or elapsed grace never blocks work.
    IF p_members > 1 AND EXISTS (
        SELECT 1 FROM otel_plan.task t JOIN otel_plan.state s
             ON t.id = s.id AND t.plan_no = s.plan_no
        WHERE t.id = p_id AND t.holder = p_holder AND t.done
        GROUP BY s.task_count
        HAVING count(*) >= (s.task_count + least(p_members, 64) - 1) / least(p_members, 64)
            AND max(t.done_at) > clock_timestamp() - interval '2 seconds'
    ) THEN
        RETURN;
    END IF;
    SELECT t.* INTO picked FROM otel_plan.task t JOIN otel_plan.state s
        ON t.id = s.id AND t.plan_no = s.plan_no
    WHERE t.id = p_id AND NOT t.done AND t.expires_at <= clock_timestamp()
    ORDER BY t.slot LIMIT 1 FOR UPDATE OF t SKIP LOCKED;
    IF FOUND THEN
        RETURN QUERY UPDATE otel_plan.task t
        SET holder = p_holder, generation = nextval('otel_plan.task_generation'),
            expires_at = clock_timestamp() + interval '12 seconds'
        WHERE (t.id, t.plan_no, t.slot) = (picked.id, picked.plan_no, picked.slot)
            AND t.expires_at <= clock_timestamp() AND NOT t.done
        RETURNING t.generation, t.revision, otel_plan.ts_text(t.cursor_ts), t.cursor_tie,
                  otel_plan.ts_text(t.high_ts), t.high_tie;
    END IF;
END;
$$;

CREATE FUNCTION otel_plan.renew_task(p_id text, p_holder text, p_generation bigint)
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM otel_plan.task WHERE id = p_id AND generation = p_generation FOR UPDATE;
    UPDATE otel_plan.task SET expires_at = clock_timestamp() + interval '12 seconds'
    WHERE id = p_id AND holder = p_holder AND generation = p_generation
        AND NOT done AND expires_at > clock_timestamp();
    RETURN FOUND;
END;
$$;

CREATE FUNCTION otel_plan.ack_task(
    p_id text, p_holder text, p_generation bigint, p_revision bigint, p_ts text, p_tie bigint
)
RETURNS SETOF bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM otel_plan.task WHERE id = p_id AND generation = p_generation FOR UPDATE;
    RETURN QUERY UPDATE otel_plan.task t
    SET revision = t.revision + 1, cursor_ts = p_ts::timestamptz, cursor_tie = p_tie
    WHERE t.id = p_id AND t.holder = p_holder AND t.generation = p_generation
        AND NOT t.done AND t.expires_at > clock_timestamp() AND t.revision = p_revision
        AND (p_ts::timestamptz, p_tie) > (t.cursor_ts, t.cursor_tie)
        AND (p_ts::timestamptz, p_tie) <= (t.high_ts, t.high_tie)
        AND EXISTS (SELECT 1 FROM public.events WHERE (event_ts, event_id) = (p_ts::timestamptz, p_tie))
    RETURNING t.revision;
END;
$$;

CREATE FUNCTION otel_plan.finish_task(p_id text, p_holder text, p_generation bigint, p_revision bigint)
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM otel_plan.task WHERE id = p_id AND generation = p_generation FOR UPDATE;
    UPDATE otel_plan.task t SET done = true, done_at = clock_timestamp(), expires_at = '-infinity'
    WHERE t.id = p_id AND t.holder = p_holder AND t.generation = p_generation
        AND NOT t.done AND t.expires_at > clock_timestamp() AND t.revision = p_revision
        AND NOT EXISTS (
            SELECT 1 FROM public.events e
            WHERE (e.event_ts, e.event_id) > (t.cursor_ts, t.cursor_tie)
              AND (e.event_ts, e.event_id) <= (t.high_ts, t.high_tie)
        );
    RETURN FOUND;
END;
$$;

CREATE FUNCTION otel_plan.release_task(p_id text, p_holder text, p_generation bigint)
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM otel_plan.task WHERE id = p_id AND generation = p_generation FOR UPDATE;
    UPDATE otel_plan.task SET holder = NULL, expires_at = '-infinity'
    WHERE id = p_id AND holder = p_holder AND generation = p_generation AND NOT done;
    RETURN FOUND;
END;
$$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA otel_plan FROM PUBLIC;
COMMIT;
