-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

BEGIN;
CREATE SCHEMA otel_lease;

CREATE TABLE otel_lease.source (
    id text PRIMARY KEY,
    fingerprint text NOT NULL,
    mode text NOT NULL DEFAULT 'leased-single',
    holder text,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    expires_at timestamptz NOT NULL DEFAULT '-infinity',
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    cursor_data text CHECK (octet_length(cursor_data) <= 16384),
    CHECK ((revision = 0) = (cursor_data IS NULL))
);

-- All transitions take the same row lock before checking wall-clock expiry.
-- The runtime invokes each function in its own bounded autocommit statement.
CREATE FUNCTION otel_lease.acquire(p_id text, p_fingerprint text, p_holder text)
RETURNS TABLE(generation bigint, revision bigint, cursor_data text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, otel_lease AS $$
DECLARE
    held otel_lease.source%ROWTYPE;
BEGIN
    INSERT INTO otel_lease.source(id, fingerprint) VALUES (p_id, p_fingerprint)
    ON CONFLICT (id) DO NOTHING;
    SELECT s.* INTO STRICT held FROM otel_lease.source s WHERE s.id = p_id FOR UPDATE;
    IF held.fingerprint <> p_fingerprint OR held.mode <> 'leased-single' THEN
        RAISE EXCEPTION 'source identity mismatch' USING ERRCODE = '22023';
    END IF;
    IF held.expires_at <= clock_timestamp() THEN
        RETURN QUERY UPDATE otel_lease.source s
        SET holder = p_holder, generation = s.generation + 1,
            expires_at = clock_timestamp() + interval '12 seconds'
        WHERE s.id = p_id RETURNING s.generation, s.revision, s.cursor_data;
    END IF;
END;
$$;

CREATE FUNCTION otel_lease.renew(p_id text, p_holder text, p_generation bigint)
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, otel_lease AS $$
BEGIN
    PERFORM 1 FROM otel_lease.source WHERE id = p_id FOR UPDATE;
    UPDATE otel_lease.source SET expires_at = clock_timestamp() + interval '12 seconds'
    WHERE id = p_id AND mode = 'leased-single' AND holder = p_holder
        AND generation = p_generation AND expires_at > clock_timestamp();
    RETURN FOUND;
END;
$$;

CREATE FUNCTION otel_lease.commit_cursor(
    p_id text, p_holder text, p_generation bigint, p_revision bigint, p_cursor text
)
RETURNS SETOF bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, otel_lease AS $$
BEGIN
    PERFORM 1 FROM otel_lease.source WHERE id = p_id FOR UPDATE;
    RETURN QUERY UPDATE otel_lease.source s
    SET revision = s.revision + 1, cursor_data = p_cursor
    WHERE s.id = p_id AND s.mode = 'leased-single' AND s.holder = p_holder
        AND s.generation = p_generation AND s.expires_at > clock_timestamp()
        AND s.revision = p_revision RETURNING s.revision;
END;
$$;

CREATE FUNCTION otel_lease.release(p_id text, p_holder text, p_generation bigint)
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, otel_lease AS $$
BEGIN
    PERFORM 1 FROM otel_lease.source WHERE id = p_id FOR UPDATE;
    UPDATE otel_lease.source SET holder = NULL, expires_at = '-infinity'
    WHERE id = p_id AND mode = 'leased-single' AND holder = p_holder AND generation = p_generation;
    RETURN FOUND;
END;
$$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA otel_lease FROM PUBLIC;
COMMIT;
