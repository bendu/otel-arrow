#!/usr/bin/env bash
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd -- "$(dirname -- "$0")"
ns=otel-leased-poc
# Refuse to act on an implicit current context or a context other than the POC's.
: "${LEASED_DEMO_CONTEXT:?set LEASED_DEMO_CONTEXT=kind-otel-leased-poc}"
[[ "$LEASED_DEMO_CONTEXT" == kind-otel-leased-poc ]]
k() { kubectl --context "$LEASED_DEMO_CONTEXT" -n "$ns" "$@"; }

case "${1:-}" in
    up)
        k create namespace "$ns"
        admin=$(openssl rand -hex 16)
        reader=$(openssl rand -hex 16)
        progress=$(openssl rand -hex 16)
        k create secret generic pg-bootstrap --from-literal=POSTGRES_PASSWORD="$admin" \
            --from-literal=READER_PASSWORD="$reader" --from-literal=PROGRESS_PASSWORD="$progress"
        k create secret generic pg-reader --from-literal=username=leased_reader --from-literal=password="$reader"
        k create secret generic pg-progress \
            --from-literal=dsn="host=pg dbname=progress user=leased_progress password=$progress sslmode=disable"
        k create configmap pg-init --from-file=fixture.sql --from-file=coordination.inc=coordination.sql
        k create configmap sink --from-file=sink.py
        k create configmap collector --from-file=collector.yaml
        k apply -f demo.yaml
        for workload in pg sink collector; do
            k rollout status "deployment/$workload" --timeout=150s
        done
        ;;
    state)
        k exec deploy/pg -- psql -X -U postgres -d progress -x -c \
            'SELECT *, expires_at > clock_timestamp() AS active FROM otel_lease.source;'
        ;;
    lock-test)
        k exec -i deploy/pg -- psql -X -U postgres -d progress < fence_test.sql
        ;;
    ack|once|nack|hold)
        mode=$1
        if [[ "$mode" == once && $# -eq 2 ]]; then
            ip=$(k get pod "$2" -o jsonpath='{.status.podIP}')
            [[ -n "$ip" ]]
            mode="once:$ip"
        elif [[ $# -ne 1 ]]; then
            exit 2
        fi
        k exec deploy/sink -- sh -c 'printf "%s\n" "$1" > /tmp/next-mode && mv /tmp/next-mode /tmp/mode' -- "$mode"
        ;;
    down)
        k delete namespace "$ns" --wait=true
        ;;
    *)
        echo "usage: $0 {up|state|lock-test|ack|once [pod]|nack|hold|down}" >&2
        exit 2
        ;;
esac
