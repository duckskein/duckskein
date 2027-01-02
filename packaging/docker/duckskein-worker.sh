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

parse_bool_env() {
    local value="$1"
    local lower=""
    lower="$(printf "%s" "$value" | tr '[:upper:]' '[:lower:]')"
    case "$lower" in
        true|1)
            printf "true"
            ;;
        false|0)
            printf "false"
            ;;
        *)
            return 1
            ;;
    esac
}

resolve_local_config_path() {
    local cfg="$1"
    case "$cfg" in
        file://localhost/*)
            cfg="/${cfg#file://localhost/}"
            ;;
        file://*)
            cfg="${cfg#file://}"
            ;;
        *://*)
            return 1
            ;;
    esac
    case "$cfg" in
        "~")
            cfg="${HOME:-~}"
            ;;
        "~/"*)
            cfg="${HOME:-~}/${cfg#\~/}"
            ;;
    esac
    printf "%s" "$cfg"
}

extract_config_worker_endpoint() {
    local cfg="$1"
    local resolved=""
    resolved="$(resolve_local_config_path "$cfg")" || return 0
    if [ -f "$resolved" ] && [ -r "$resolved" ]; then
        awk '
        BEGIN {
            depth = 0; seen_root = 0; in_str = 0; esc = 0; str = "";
            expect_key = 0; expect_colon = 0; expect_val = 0; matched_key = 0;
        }
        {
            n = length($0);
            for (i = 1; i <= n; i++) {
                ch = substr($0, i, 1);
                if (in_str) {
                    if (esc) {
                        str = str ch;
                        esc = 0;
                    } else if (ch == "\\") {
                        esc = 1;
                    } else if (ch == "\"") {
                        in_str = 0;
                        if (depth == 1) {
                            if (expect_key) {
                                matched_key = (str == "worker_endpoint");
                                expect_key = 0;
                                expect_colon = 1;
                            } else if (expect_val) {
                                if (matched_key) {
                                    print str;
                                    exit 0;
                                }
                                expect_val = 0;
                                matched_key = 0;
                            }
                        }
                    } else {
                        str = str ch;
                    }
                    continue;
                }
                if (ch == " " || ch == "\t" || ch == "\r" || ch == "\n") {
                    continue;
                }
                if (ch == "\"") {
                    in_str = 1;
                    esc = 0;
                    str = "";
                } else if (ch == "{") {
                    if (!seen_root) {
                        seen_root = 1;
                        depth = 1;
                        expect_key = 1;
                    } else {
                        if (depth == 1 && expect_val) {
                            expect_val = 0;
                            matched_key = 0;
                        }
                        depth++;
                    }
                } else if (ch == "[") {
                    if (!seen_root) {
                        exit 0;
                    }
                    if (depth == 1 && expect_val) {
                        expect_val = 0;
                        matched_key = 0;
                    }
                    depth++;
                } else if (ch == "}" || ch == "]") {
                    depth--;
                    if (depth <= 0) {
                        exit 0;
                    }
                } else if (depth == 1) {
                    if (ch == ":" && expect_colon) {
                        expect_colon = 0;
                        expect_val = 1;
                    } else if (ch == ",") {
                        expect_key = 1;
                        expect_colon = 0;
                        expect_val = 0;
                        matched_key = 0;
                    } else if (expect_val) {
                        expect_val = 0;
                        matched_key = 0;
                    }
                }
            }
        }
        ' "$resolved"
    fi
}

extract_config_tls_field() {
    local cfg="$1"
    local target="$2"
    local resolved=""
    resolved="$(resolve_local_config_path "$cfg")" || return 0
    if [ -f "$resolved" ] && [ -r "$resolved" ]; then
        awk -v target="$target" '
        BEGIN {
            depth = 0; seen_root = 0; in_str = 0; esc = 0; str = "";
            expect_key = 0; expect_colon = 0; expect_val = 0; matched_tls = 0;
            in_tls = 0; tls_expect_key = 0; tls_expect_colon = 0; tls_expect_val = 0;
            tls_matched = 0; bare = ""; in_bare = 0;
        }
        function flush_bare() {
            if (in_bare) {
                if (in_tls && depth == 2 && tls_expect_val && tls_matched) {
                    print bare;
                    exit 0;
                }
                in_bare = 0;
                bare = "";
                if (in_tls && depth == 2 && tls_expect_val) {
                    tls_expect_val = 0;
                    tls_matched = 0;
                }
            }
        }
        {
            n = length($0);
            for (i = 1; i <= n; i++) {
                ch = substr($0, i, 1);
                if (in_str) {
                    if (esc) {
                        str = str ch;
                        esc = 0;
                    } else if (ch == "\\") {
                        esc = 1;
                    } else if (ch == "\"") {
                        in_str = 0;
                        if (depth == 1) {
                            if (expect_key) {
                                matched_tls = (str == "tls");
                                expect_key = 0;
                                expect_colon = 1;
                            } else if (expect_val) {
                                expect_val = 0;
                                matched_tls = 0;
                            }
                        } else if (in_tls && depth == 2) {
                            if (tls_expect_key) {
                                tls_matched = (str == target);
                                tls_expect_key = 0;
                                tls_expect_colon = 1;
                            } else if (tls_expect_val) {
                                if (tls_matched) {
                                    print str;
                                    exit 0;
                                }
                                tls_expect_val = 0;
                                tls_matched = 0;
                            }
                        }
                    } else {
                        str = str ch;
                    }
                    continue;
                }
                if (ch == " " || ch == "\t" || ch == "\r" || ch == "\n") {
                    flush_bare();
                    continue;
                }
                if (ch == "\"") {
                    flush_bare();
                    in_str = 1;
                    esc = 0;
                    str = "";
                } else if (ch == "{") {
                    flush_bare();
                    if (!seen_root) {
                        seen_root = 1;
                        depth = 1;
                        expect_key = 1;
                    } else if (depth == 1 && expect_val && matched_tls) {
                        depth = 2;
                        in_tls = 1;
                        tls_expect_key = 1;
                        tls_expect_colon = 0;
                        tls_expect_val = 0;
                        tls_matched = 0;
                        expect_val = 0;
                        matched_tls = 0;
                    } else {
                        if (depth == 1 && expect_val) {
                            expect_val = 0;
                            matched_tls = 0;
                        } else if (in_tls && depth == 2 && tls_expect_val) {
                            tls_expect_val = 0;
                            tls_matched = 0;
                        }
                        depth++;
                    }
                } else if (ch == "[") {
                    flush_bare();
                    if (!seen_root) {
                        exit 0;
                    }
                    if (depth == 1 && expect_val) {
                        expect_val = 0;
                        matched_tls = 0;
                    } else if (in_tls && depth == 2 && tls_expect_val) {
                        tls_expect_val = 0;
                        tls_matched = 0;
                    }
                    depth++;
                } else if (ch == "}" || ch == "]") {
                    flush_bare();
                    if (in_tls && depth == 2) {
                        exit 0;
                    }
                    depth--;
                    if (depth <= 0) {
                        exit 0;
                    }
                } else if (depth == 1) {
                    if (ch == ":" && expect_colon) {
                        expect_colon = 0;
                        expect_val = 1;
                    } else if (ch == ",") {
                        expect_key = 1;
                        expect_colon = 0;
                        expect_val = 0;
                        matched_tls = 0;
                    } else if (expect_val) {
                        expect_val = 0;
                        matched_tls = 0;
                    }
                } else if (in_tls && depth == 2) {
                    if (ch == ":" && tls_expect_colon) {
                        tls_expect_colon = 0;
                        tls_expect_val = 1;
                    } else if (ch == ",") {
                        flush_bare();
                        tls_expect_key = 1;
                        tls_expect_colon = 0;
                        tls_expect_val = 0;
                        tls_matched = 0;
                    } else if (tls_expect_val) {
                        in_bare = 1;
                        bare = bare ch;
                    }
                }
            }
            flush_bare();
        }
        ' "$resolved"
    fi
}

normalize_probe_endpoint() {
    local ep="$1"
    local host=""
    local port=""
    if [[ "$ep" == \[*\]:* ]]; then
        host="${ep#\[}"
        host="${host%%\]:*}"
        port="${ep##*\]:}"
        if [ -z "$host" ] || [[ ! "$port" =~ ^[0-9]+$ ]]; then
            return 1
        fi
        if [ "$host" = "::" ]; then
            host="::1"
        fi
        printf "[%s]:%s" "$host" "$port"
        return 0
    fi
    if [[ "$ep" != *:* ]]; then
        return 1
    fi
    host="${ep%:*}"
    port="${ep##*:}"
    if [ -z "$host" ] || [[ ! "$port" =~ ^[0-9]+$ ]]; then
        return 1
    fi
    if [ "$host" = "0.0.0.0" ]; then
        host="127.0.0.1"
    fi
    printf "%s:%s" "$host" "$port"
}

run_healthcheck() {
    if [ ! -x "$DUCKDB_BIN" ] || [ ! -f "$DUCKSKEIN_EXTENSION_PATH" ]; then
        exit 1
    fi

    local ep="${DUCKSKEIN_ENDPOINT:-}"
    if [ -z "$ep" ] && [ -n "${DUCKSKEIN_CLUSTER_CONFIG:-}" ]; then
        ep="$(extract_config_worker_endpoint "$DUCKSKEIN_CLUSTER_CONFIG")"
    fi
    ep="${ep:-127.0.0.1:7400}"

    local probe_ep=""
    probe_ep="$(normalize_probe_endpoint "$ep")" || exit 1

    # Merge JSON cluster-config TLS settings with environment overrides matching ClusterConfigEnvOverrides semantics.
    local cert_path=""
    local key_path=""
    local ca_path=""
    local insecure_val=""
    if [ -n "${DUCKSKEIN_CLUSTER_CONFIG:-}" ]; then
        cert_path="$(extract_config_tls_field "$DUCKSKEIN_CLUSTER_CONFIG" "cert_path")"
        key_path="$(extract_config_tls_field "$DUCKSKEIN_CLUSTER_CONFIG" "key_path")"
        ca_path="$(extract_config_tls_field "$DUCKSKEIN_CLUSTER_CONFIG" "ca_path")"
        insecure_val="$(extract_config_tls_field "$DUCKSKEIN_CLUSTER_CONFIG" "insecure_plaintext")"
    fi

    local has_tls_path_override=0
    if [ -n "${DUCKSKEIN_TLS_CERT_PATH:-}" ]; then
        cert_path="${DUCKSKEIN_TLS_CERT_PATH}"
        has_tls_path_override=1
    fi
    if [ -n "${DUCKSKEIN_TLS_KEY_PATH:-}" ]; then
        key_path="${DUCKSKEIN_TLS_KEY_PATH}"
        has_tls_path_override=1
    fi
    if [ -n "${DUCKSKEIN_TLS_CA_PATH:-}" ]; then
        ca_path="${DUCKSKEIN_TLS_CA_PATH}"
        has_tls_path_override=1
    fi
    if [ -n "${DUCKSKEIN_INSECURE_PLAINTEXT:-}" ]; then
        insecure_val="$(parse_bool_env "${DUCKSKEIN_INSECURE_PLAINTEXT}")" || exit 1
        if [ "$insecure_val" = "true" ] && [ "$has_tls_path_override" -eq 0 ]; then
            cert_path=""
            key_path=""
            ca_path=""
        fi
    fi

    local probe_sql=""
    probe_sql="$(
        printf "LOAD '%s';\n" "$(sql_escape "$DUCKSKEIN_EXTENSION_PATH")"
        if [ -n "$cert_path" ]; then
            printf "SET GLOBAL duckskein_tls_cert_path = '%s';\n" "$(sql_escape "$cert_path")"
        fi
        if [ -n "$key_path" ]; then
            printf "SET GLOBAL duckskein_tls_key_path = '%s';\n" "$(sql_escape "$key_path")"
        fi
        if [ -n "$ca_path" ]; then
            printf "SET GLOBAL duckskein_tls_ca_path = '%s';\n" "$(sql_escape "$ca_path")"
        fi
        if [ "$insecure_val" = "true" ] || [ "$insecure_val" = "false" ]; then
            printf "SET GLOBAL duckskein_insecure_plaintext = %s;\n" "$insecure_val"
        fi
        # duckskein_add_worker sends a protocol HELLO (with mTLS when configured) and fails if the Worker is
        # unreachable, reports a mismatched build_id, is invalidated, or is draining/stopping.
        printf "CALL duckskein_create_cluster('_healthcheck');\n"
        printf "CALL duckskein_add_worker('_healthcheck', '%s');\n" "$(sql_escape "$probe_ep")"
    )"

    # Clear DUCKSKEIN_CLUSTER_CONFIG so the probe process does not auto-bind the Worker's own endpoint on LOAD.
    printf "%s\n" "$probe_sql" | DUCKSKEIN_CLUSTER_CONFIG="" "$DUCKDB_BIN" -no-agent -unsigned -bail >/dev/null
}

if [ "${1:-}" = "--healthcheck" ]; then
    run_healthcheck
    exit $?
fi

if [ ! -x "$DUCKDB_BIN" ]; then
    echo "duckskein-worker: DuckDB binary not found or not executable: '${DUCKDB_BIN}'" >&2
    exit 2
fi

validate_uint "DUCKSKEIN_STOP_WAIT_MS" "$DUCKSKEIN_STOP_WAIT_MS"
if [ -n "${DUCKSKEIN_THREADS:-}" ]; then
    validate_uint "DUCKSKEIN_THREADS" "$DUCKSKEIN_THREADS"
fi
if [ -n "${DUCKSKEIN_MAX_CONCURRENT_QUERIES:-}" ]; then
    validate_uint "DUCKSKEIN_MAX_CONCURRENT_QUERIES" "$DUCKSKEIN_MAX_CONCURRENT_QUERIES"
fi
insecure_sql=""
if [ -n "${DUCKSKEIN_INSECURE_PLAINTEXT:-}" ]; then
    if ! insecure_sql="$(parse_bool_env "${DUCKSKEIN_INSECURE_PLAINTEXT}")"; then
        echo "duckskein-worker: DUCKSKEIN_INSECURE_PLAINTEXT must be true or false" >&2
        exit 2
    fi
fi

cluster_config="${DUCKSKEIN_CLUSTER_CONFIG:-}"
resolved_cluster_config=""
config_worker_endpoint=""
if [ -n "$cluster_config" ]; then
    resolved_cluster_config="$(resolve_local_config_path "$cluster_config" || true)"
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
        elif [ -n "$resolved_cluster_config" ] && [ -f "$resolved_cluster_config" ] && [ -r "$resolved_cluster_config" ]; then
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
