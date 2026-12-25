#!/usr/bin/env bash
# Entrypoint for a long-running DuckSkein Worker process.
# Handles graceful shutdown on SIGTERM/SIGINT by calling duckskein_stop_worker(wait_ms := ...).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ -z "${DUCKDB_BIN:-}" ]; then
    if [ -x "${SCRIPT_DIR}/duckdb" ]; then
        DUCKDB_BIN="${SCRIPT_DIR}/duckdb"
    elif [ -x "/usr/local/bin/duckdb" ]; then
        DUCKDB_BIN="/usr/local/bin/duckdb"
    elif command -v duckdb >/dev/null 2>&1; then
        DUCKDB_BIN="$(command -v duckdb)"
    else
        DUCKDB_BIN="/usr/local/bin/duckdb"
    fi
fi
if [ -z "${DUCKSKEIN_EXTENSION_PATH:-}" ]; then
    if [ -f "${SCRIPT_DIR}/duckskein.duckdb_extension" ]; then
        DUCKSKEIN_EXTENSION_PATH="${SCRIPT_DIR}/duckskein.duckdb_extension"
    else
        DUCKSKEIN_EXTENSION_PATH="/usr/local/lib/duckskein/duckskein.duckdb_extension"
    fi
fi
DUCKSKEIN_STOP_WAIT_MS="${DUCKSKEIN_STOP_WAIT_MS:-5000}"

if [ ! -x "$DUCKDB_BIN" ]; then
    echo "duckskein-worker: DuckDB binary not found or not executable: '${DUCKDB_BIN}'" >&2
    exit 2
fi

sql_escape() {
    printf "%s" "$1" | sed "s/'/''/g"
}

validate_uint() {
    local name="$1"
    local value="$2"
    if [[ ! "$value" =~ ^[0-9]+$ ]]; then
        echo "duckskein-worker: ${name} must be a non-negative integer, got '${value}'" >&2
        exit 2
    fi
}

extract_config_worker_endpoint() {
    local cfg="$1"
    if [ -r "$cfg" ]; then
        tr -d '\r\n' < "$cfg" | sed -nE 's/.*"worker_endpoint"[[:space:]]*:[[:space:]]*"([^"]*)".*/\1/p'
    fi
}

validate_uint "DUCKSKEIN_STOP_WAIT_MS" "$DUCKSKEIN_STOP_WAIT_MS"
if [ -n "${DUCKSKEIN_THREADS:-}" ]; then
    validate_uint "DUCKSKEIN_THREADS" "$DUCKSKEIN_THREADS"
fi
if [ -n "${DUCKSKEIN_MAX_CONCURRENT_QUERIES:-}" ]; then
    validate_uint "DUCKSKEIN_MAX_CONCURRENT_QUERIES" "$DUCKSKEIN_MAX_CONCURRENT_QUERIES"
fi
insecure_sql=""
if [ -n "${DUCKSKEIN_INSECURE_PLAINTEXT:-}" ]; then
    case "${DUCKSKEIN_INSECURE_PLAINTEXT}" in
        true|TRUE|1)
            insecure_sql="true"
            ;;
        false|FALSE|0)
            insecure_sql="false"
            ;;
        *)
            echo "duckskein-worker: DUCKSKEIN_INSECURE_PLAINTEXT must be true or false" >&2
            exit 2
            ;;
    esac
fi

cluster_config="${DUCKSKEIN_CLUSTER_CONFIG:-}"
config_worker_endpoint=""
if [ -n "$cluster_config" ]; then
    config_worker_endpoint="$(extract_config_worker_endpoint "$cluster_config")"
    if [ -n "$config_worker_endpoint" ] && [ -n "${DUCKSKEIN_ENDPOINT:-}" ] && \
       [ "$DUCKSKEIN_ENDPOINT" != "$config_worker_endpoint" ]; then
        echo "duckskein-worker: DUCKSKEIN_ENDPOINT ('${DUCKSKEIN_ENDPOINT}') conflicts with worker_endpoint ('${config_worker_endpoint}') in DUCKSKEIN_CLUSTER_CONFIG" >&2
        exit 2
    fi
fi

emit_env_overrides() {
    if [ -n "${DUCKSKEIN_TLS_CERT_PATH:-}" ]; then
        printf "SET GLOBAL duckskein_tls_cert_path = '%s';\n" "$(sql_escape "$DUCKSKEIN_TLS_CERT_PATH")"
    fi
    if [ -n "${DUCKSKEIN_TLS_KEY_PATH:-}" ]; then
        printf "SET GLOBAL duckskein_tls_key_path = '%s';\n" "$(sql_escape "$DUCKSKEIN_TLS_KEY_PATH")"
    fi
    if [ -n "${DUCKSKEIN_TLS_CA_PATH:-}" ]; then
        printf "SET GLOBAL duckskein_tls_ca_path = '%s';\n" "$(sql_escape "$DUCKSKEIN_TLS_CA_PATH")"
    fi
    if [ -n "$insecure_sql" ]; then
        printf "SET GLOBAL duckskein_insecure_plaintext = %s;\n" "$insecure_sql"
    fi
    if [ -n "${DUCKSKEIN_MAX_CONCURRENT_QUERIES:-}" ]; then
        printf "SET GLOBAL duckskein_max_concurrent_queries = %s;\n" "$DUCKSKEIN_MAX_CONCURRENT_QUERIES"
    fi
}

build_startup_sql() {
    if [ -n "${DUCKSKEIN_MEMORY_LIMIT:-}" ]; then
        printf "SET memory_limit = '%s';\n" "$(sql_escape "$DUCKSKEIN_MEMORY_LIMIT")"
    fi
    if [ -n "${DUCKSKEIN_THREADS:-}" ]; then
        printf "SET threads = %s;\n" "$DUCKSKEIN_THREADS"
    fi

    # When DUCKSKEIN_CLUSTER_CONFIG is set, LOAD auto-loads it while merging any DUCKSKEIN_TLS_*,
    # DUCKSKEIN_INSECURE_PLAINTEXT, and DUCKSKEIN_MAX_CONCURRENT_QUERIES overrides before validation and binding.
    printf "LOAD '%s';\n" "$(sql_escape "$DUCKSKEIN_EXTENSION_PATH")"

    if [ -n "$cluster_config" ]; then
        if [ -n "$config_worker_endpoint" ]; then
            # LOAD already started the config-bound Worker with merged environment overrides.
            :
        elif [ -r "$cluster_config" ]; then
            endpoint="${DUCKSKEIN_ENDPOINT:-127.0.0.1:7400}"
            printf "CALL duckskein_start_worker('%s');\n" "$(sql_escape "$endpoint")"
        elif [ -n "${DUCKSKEIN_ENDPOINT:-}" ]; then
            printf "CALL duckskein_start_worker('%s');\n" "$(sql_escape "$DUCKSKEIN_ENDPOINT")"
        fi
    else
        emit_env_overrides
        endpoint="${DUCKSKEIN_ENDPOINT:-127.0.0.1:7400}"
        printf "CALL duckskein_start_worker('%s');\n" "$(sql_escape "$endpoint")"
    fi
}

work_dir=""
duckdb_pid=""
fd3_open=0
startup_sent=0
stop_requested=0
stop_sent=0
signal_caught=0

cleanup() {
    if [ "$fd3_open" -eq 1 ]; then
        exec 3>&- 2>/dev/null || true
        fd3_open=0
    fi
    if [ -n "$work_dir" ]; then
        rm -rf "$work_dir"
    fi
}
trap cleanup EXIT

send_stop() {
    if [ "$startup_sent" -eq 1 ] && [ "$stop_sent" -eq 0 ]; then
        stop_sent=1
        printf "CALL duckskein_stop_worker(%s);\n.exit\n" "$DUCKSKEIN_STOP_WAIT_MS" >&3 2>/dev/null || true
    fi
}

shutdown() {
    stop_requested=1
    signal_caught=1
    send_stop
}
trap shutdown SIGTERM SIGINT

startup_sql="$(build_startup_sql)"
if [ "$stop_requested" -eq 1 ]; then
    exit 0
fi

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/duckskein-worker.XXXXXX")"
fifo="${work_dir}/stdin.fifo"
mkfifo "$fifo"
if [ "$stop_requested" -eq 1 ]; then
    exit 0
fi

# Put DuckDB in its own process group so SIGINT/SIGTERM sent to this script's process group does not bypass
# shutdown() and interrupt duckskein_stop_worker(wait_ms).
set -m
"$DUCKDB_BIN" -unsigned -bail < "$fifo" &
duckdb_pid=$!
set +m
exec 3>"$fifo"
fd3_open=1

if [ "$stop_requested" -eq 1 ]; then
    stop_sent=1
    printf ".exit\n" >&3 2>/dev/null || true
else
    printf "%s\n" "$startup_sql" >&3 2>/dev/null || true
    startup_sent=1
    if [ "$stop_requested" -eq 1 ]; then
        send_stop
    fi
fi

# Wait in a loop so trapping SIGTERM/SIGINT runs shutdown() and then reaps DuckDB's final exit status even if
# DuckDB finishes before the loop checks again.
exit_status=0
while true; do
    signal_caught=0
    if wait "$duckdb_pid"; then
        exit_status=0
        break
    else
        status=$?
        if [ "$signal_caught" -eq 1 ]; then
            continue
        fi
        exit_status=$status
        break
    fi
done

exit "$exit_status"
