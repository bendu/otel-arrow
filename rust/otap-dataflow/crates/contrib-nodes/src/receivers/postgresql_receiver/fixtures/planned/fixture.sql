-- Copyright The OpenTelemetry Authors
-- SPDX-License-Identifier: Apache-2.0

\set ON_ERROR_STOP on
\getenv reader_password READER_PASSWORD
\getenv progress_password PROGRESS_PASSWORD
\getenv mode DEMO_MODE
SELECT :'mode' = 'planned' AS planned, :'mode' IN ('planned', 'leased') AS valid \gset
\if :valid
\else
    \echo Invalid DEMO_MODE; expected planned or leased
    SELECT 1 / 0;
\endif
CREATE ROLE leased_reader LOGIN PASSWORD :'reader_password';
CREATE ROLE leased_progress LOGIN PASSWORD :'progress_password';
CREATE DATABASE fixture;
REVOKE CONNECT ON DATABASE fixture FROM PUBLIC;
GRANT CONNECT ON DATABASE fixture TO leased_reader, leased_progress;
\connect fixture
\ir leased.inc
\ir planned.inc
GRANT SELECT ON public.events TO leased_reader;
\if :planned
    SELECT otel_plan.bootstrap('leased-demo', '2025-12-31T23:59:59Z', 0);
    GRANT USAGE ON SCHEMA otel_plan TO leased_progress;
    GRANT EXECUTE ON FUNCTION
        otel_plan.step(text, text, text, text, bigint, bigint, integer, bigint, boolean),
        otel_plan.claim(text, text, text, text, bigint, integer),
        otel_plan.renew_task(text, text, bigint),
        otel_plan.ack_task(text, text, bigint, bigint, text, bigint),
        otel_plan.finish_task(text, text, bigint, bigint),
        otel_plan.release_task(text, text, bigint)
    TO leased_progress;
\else
    GRANT USAGE ON SCHEMA otel_lease TO leased_progress;
    GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA otel_lease TO leased_progress;
\endif
