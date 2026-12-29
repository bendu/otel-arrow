-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

\set ON_ERROR_STOP on
\getenv reader_password READER_PASSWORD
\getenv progress_password PROGRESS_PASSWORD
CREATE ROLE leased_reader LOGIN PASSWORD :'reader_password';
CREATE ROLE leased_progress LOGIN PASSWORD :'progress_password';
CREATE DATABASE fixture;
CREATE DATABASE progress;
REVOKE CONNECT ON DATABASE fixture FROM PUBLIC;
REVOKE CONNECT ON DATABASE progress FROM PUBLIC;
GRANT CONNECT ON DATABASE fixture TO leased_reader;
GRANT CONNECT ON DATABASE progress TO leased_progress;
\connect fixture
CREATE TABLE public.events (
    event_ts timestamptz NOT NULL,
    event_id bigint NOT NULL,
    actor text NOT NULL,
    PRIMARY KEY (event_ts, event_id)
);
GRANT SELECT ON public.events TO leased_reader;
INSERT INTO public.events
SELECT '2026-01-01T00:00:00Z'::timestamptz + make_interval(secs => (id / 3)::int),
       id, 'synthetic'
FROM generate_series(1, 128) AS id ORDER BY id;
\connect progress
\ir coordination.inc
GRANT USAGE ON SCHEMA otel_lease TO leased_progress;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA otel_lease TO leased_progress;
