#!/usr/bin/env bash
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd -- "$(dirname -- "$0")"
ns=otel-leased-poc
: "${LEASED_DEMO_CONTEXT:?set LEASED_DEMO_CONTEXT=kind-otel-leased-poc}"
[[ "$LEASED_DEMO_CONTEXT" == kind-otel-leased-poc ]]
k() { kubectl --context "$LEASED_DEMO_CONTEXT" -n "$ns" "$@"; }
pg() { k exec deploy/pg -- psql -X -U postgres -d fixture -v ON_ERROR_STOP=1 "$@"; }
sink() {
    local mode=$1 ip
    if [[ "$mode" == once && $# -eq 2 ]]; then
        ip=$(k get pod "$2" -o jsonpath='{.status.podIP}')
        [[ -n "$ip" ]] || { echo 'Target pod has no IP' >&2; return 1; }
        mode="once:$ip"
    elif [[ $# -ne 1 ]]; then
        echo 'Only once accepts a pod argument' >&2
        return 2
    fi
    k exec deploy/sink -- sh -c 'printf "%s\n" "$1" > /tmp/next-mode && mv /tmp/next-mode /tmp/mode' -- "$mode"
}
stats() {
    pg -c 'SELECT clock_timestamp(), xact_commit, xact_rollback, tup_returned, tup_fetched,
                  blks_hit, blks_read, temp_bytes
           FROM pg_stat_database WHERE datname = current_database();'
}

if [[ "${1:-}" != up && -n "${1:-}" ]]; then
    [[ "$(k get namespace "$ns" -o 'jsonpath={.metadata.labels.otel-plan-demo}')" == true ]] \
        || { echo "Refusing to use a namespace not created by this demo" >&2; exit 1; }
fi

case "${1:-}" in
    up)
        mode=${2:-planned}
        rows=${3:-128}
        [[ "$mode" == planned || "$mode" == leased ]] || { echo "Invalid mode: $mode" >&2; exit 2; }
        if ! [[ "$rows" =~ ^[1-9][0-9]{0,3}$ ]] || ((rows > 4096)); then
            echo 'Expected a row count between 1 and 4096' >&2
            exit 2
        fi
        tmp=$(mktemp -d)
        trap 'rm -f -- "$tmp/collector.yaml"; rmdir -- "$tmp"' EXIT
        sed -e 's/max_rows_per_poll: 4$/max_rows_per_poll: 128/' \
            -e 's/fetch_size_rows: 4$/fetch_size_rows: 128/' \
            -e 's/max_batch_bytes: 64 KiB$/max_batch_bytes: 1 MiB/' \
            -e 's/max_pages: 128$/max_pages: 1024/' \
            -e 's/max_duration: 30s$/max_duration: 5m/' \
            ../leased/collector.yaml | awk -v mode="$mode" '
                mode == "planned" && /^              progress_store:$/ {
                    print "              planning:"
                    print "                enabled: true"
                    print "                interval: 2s"
                    print "                minimum_tasks: 2"
                    print "                maximum_tasks: 4"
                    print "                tasks_per_executor: 2"
                    print "                upper_bound_lag: 30s"
                    print "                strategy: {type: even_timestamp}"
                    print "                balance_acquisition: true"
                    print "                plan_store:"
                    getline
                    print "  " $0
                    next
                }
                { print }
            ' > "$tmp/collector.yaml"
        k create namespace "$ns"
        k label namespace "$ns" otel-plan-demo=true
        admin=$(openssl rand -hex 16)
        reader=$(openssl rand -hex 16)
        progress=$(openssl rand -hex 16)
        k create secret generic pg-bootstrap --from-literal=POSTGRES_PASSWORD="$admin" \
            --from-literal=READER_PASSWORD="$reader" --from-literal=PROGRESS_PASSWORD="$progress" \
            --from-literal=DEMO_MODE="$mode"
        k create secret generic pg-reader --from-literal=username=leased_reader --from-literal=password="$reader"
        k create secret generic pg-progress \
            --from-literal=dsn="host=pg dbname=fixture user=leased_progress password=$progress sslmode=disable"
        k create configmap pg-init --from-file=fixture.sql --from-file=leased.inc=../leased/coordination.sql \
            --from-file=planned.inc=coordination.sql
        k create configmap sink --from-file=../leased/sink.py
        k create configmap collector --from-file="$tmp/collector.yaml"
        sed -e 's/^  replicas: 2$/  replicas: 0/' \
            -e "s/image: leased-postgresql:poc$/image: planned-postgresql:$mode/" \
            ../leased/demo.yaml | k apply -f -
        for workload in pg sink; do
            k rollout status "deployment/$workload" --timeout=150s
        done
        pg -c "SELECT otel_plan.append_events('2026-01-01T00:00:00Z',1,$rows); ANALYZE public.events;"
        k scale deployment/collector --replicas=2
        k rollout status deployment/collector --timeout=150s
        ;;
    state)
        pg -x -c 'SELECT *, expires_at > clock_timestamp() AS lease_active FROM otel_lease.source;
                  TABLE otel_plan.state; TABLE otel_plan.task;'
        ;;
    bench)
        # A fresh deployment starts with the sink holding ACKs. Exclude image
        # startup/election from the timed release-to-durable-frontier phase.
        deadline=$((SECONDS + 90))
        while :; do
            row=$(pg -At -F ' ' -c "
                SELECT s.mode, f.tie, s.revision FROM otel_lease.source s CROSS JOIN otel_plan.frontier f
                WHERE s.id = 'leased-demo';")
            if [[ -n "$row" ]]; then break; fi
            (( SECONDS < deadline )) || { echo 'Timed out waiting for source startup' >&2; exit 1; }
            sleep 0.25
        done
        read -r mode target rev <<< "$row"
        [[ "$rev" == 0 ]] || { echo "Benchmark needs a fresh deployment with no ACKs" >&2; exit 1; }
        [[ "$target" == 4096 ]] || { echo 'Benchmark needs a fresh deployment seeded with 4096 rows' >&2; exit 1; }
        receipts=1
        [[ "$mode" != planned ]] || receipts=2
        deadline=$((SECONDS + 90))
        while :; do
            received=$(k logs deploy/sink | awk '/^received / {n++} END {print n+0}')
            claimed=1
            if [[ "$mode" == planned ]]; then
                claimed=$(pg -At -c "SELECT count(DISTINCT holder) FROM otel_plan.task
                                     WHERE id = 'leased-demo' AND expires_at > clock_timestamp();")
            fi
            if ((received >= receipts && claimed >= receipts)); then break; fi
            (( SECONDS < deadline )) || { echo 'Timed out waiting for initial deliveries' >&2; exit 1; }
            sleep 0.25
        done
        echo "mode=$mode rows=$target page_rows=128 fetch_rows=128"
        stats
        deadline=$((SECONDS + 300))
        start=$(date +%s%N)
        sink ack
        while :; do
            tie=$(pg -At -c "SELECT cursor_data::jsonb->>'tie_breaker' FROM otel_lease.source
                            WHERE id = 'leased-demo';")
            if [[ "$tie" == "$target" ]]; then break; fi
            (( SECONDS < deadline )) || { echo "Timed out: durable tie-breaker=$tie target=$target" >&2; exit 1; }
            sleep 0.25
        done
        echo "elapsed_ms=$(( ($(date +%s%N) - start) / 1000000 ))"
        stats
        ;;
    ack|once|nack|hold)
        sink "$@"
        ;;
    down)
        k delete namespace "$ns" --wait=true
        ;;
    *)
        echo "usage: $0 {up [planned|leased] [rows]|state|bench|ack|once [pod]|nack|hold|down}" >&2
        exit 2
        ;;
esac
