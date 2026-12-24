#!/usr/bin/env bash
# Translates PG_REDIS_* (and PG_REDIS_*_FILE) environment variables into a
# mode-0600 PostgreSQL config file (/run/postgresql/pg_redis.conf) included
# from $PGDATA/postgresql.conf before handing off to the official PostgreSQL
# docker-entrypoint.sh.
#
# Precedence (highest to lowest, standard PostgreSQL order):
#   1. Explicit CLI -c flags (e.g. `postgres -c pg_redis.port=...`)
#   2. ALTER SYSTEM (postgresql.auto.conf)
#   3. PG_REDIS_* / PG_REDIS_*_FILE environment variables (/run/postgresql/pg_redis.conf)
#   4. Built-in extension defaults in src/config.rs
set -euo pipefail

CONF_FILE="/run/postgresql/pg_redis.conf"
INCLUDE_LINE="include_if_exists = '${CONF_FILE}'"
TMP_CONF=""

die() {
    printf 'pg-redis-entrypoint: ERROR: %s\n' "$*" >&2
    exit 1
}

cleanup_tmp() {
    if [ -n "$TMP_CONF" ] && [ -e "$TMP_CONF" ]; then
        rm -f "$TMP_CONF"
    fi
}
trap cleanup_tmp EXIT

# Mirror official postgres docker-entrypoint.sh help/version check.
_pg_want_help() {
    local arg
    for arg; do
        case "$arg" in
            -'?'|--help|--describe-config|-V|--version)
                return 0
                ;;
        esac
    done
    return 1
}

# Exact allowlist of all pg_redis.* GUCs from src/config.rs:
#   "ENV_NAME:guc_name:type"  where type is string | int | bool
readonly GUC_SPECS=(
    "PG_REDIS_BIND_ADDRESS:pg_redis.bind_address:string"
    "PG_REDIS_PORT:pg_redis.port:int"
    "PG_REDIS_DATABASE:pg_redis.database:string"
    "PG_REDIS_DATABASES:pg_redis.databases:int"
    "PG_REDIS_UNLOGGED:pg_redis.unlogged:bool"
    "PG_REDIS_CACHE_ENABLED:pg_redis.cache_enabled:bool"
    "PG_REDIS_CACHE_CAPACITY:pg_redis.cache_capacity:int"
    "PG_REDIS_CACHE_MAX_BYTES:pg_redis.cache_max_bytes:int"
    "PG_REDIS_CACHE_TTL_MS:pg_redis.cache_ttl_ms:int"
    "PG_REDIS_EVICTION_INTERVAL_MS:pg_redis.eviction_interval_ms:int"
    "PG_REDIS_EVICTION_MAX_BATCHES:pg_redis.eviction_max_batches:int"
    "PG_REDIS_DISPOSABLE_DB:pg_redis.disposable_db:int"
    "PG_REDIS_DISPOSABLE_PREFIX:pg_redis.disposable_prefix:string"
    "PG_REDIS_DISPOSABLE_MAX_KEYS:pg_redis.disposable_max_keys:int"
    "PG_REDIS_REQUIREPASS:pg_redis.requirepass:string"
    "PG_REDIS_LUA_TIME_LIMIT_MS:pg_redis.lua_time_limit_ms:int"
    "PG_REDIS_MAX_CLIENTS:pg_redis.max_clients:int"
    "PG_REDIS_MAX_FRAME_BYTES:pg_redis.max_frame_bytes:int"
    "PG_REDIS_PUBSUB_QUEUE_SIZE:pg_redis.pubsub_queue_size:int"
    "PG_REDIS_TLS_PORT:pg_redis.tls_port:int"
    "PG_REDIS_TLS_CERT_FILE:pg_redis.tls_cert_file:string"
    "PG_REDIS_TLS_KEY_FILE:pg_redis.tls_key_file:string"
    "PG_REDIS_TLS_CA_CERT_FILE:pg_redis.tls_ca_cert_file:string"
    "PG_REDIS_TLS_AUTH_CLIENTS:pg_redis.tls_auth_clients:string"
)

is_known_base_var() {
    local candidate="$1"
    local spec env_name
    for spec in "${GUC_SPECS[@]}"; do
        env_name="${spec%%:*}"
        if [ "$candidate" = "$env_name" ]; then
            return 0
        fi
    done
    return 1
}

# Fail fast on unrecognized PG_REDIS_* variables (catches typos immediately).
validate_no_unknown_vars() {
    local var_name base_name
    for var_name in "${!PG_REDIS_@}"; do
        if is_known_base_var "$var_name"; then
            continue
        fi
        if [[ "$var_name" == *_FILE ]]; then
            base_name="${var_name%_FILE}"
            if is_known_base_var "$base_name"; then
                continue
            fi
        fi
        die "unknown environment variable '${var_name}'. Use PG_REDIS_<GUC_NAME> (or *_FILE) matching pg_redis.* GUCs."
    done
}

# Read a single-line value from a secret/config file into REPLY.
# Allows at most one trailing LF (or CRLF); rejects embedded newlines, CR, or NUL bytes.
read_value_from_file() {
    local file_var="$1"
    local file_path="$2"

    [ -n "$file_path" ] || die "${file_var} is set but empty."
    [ -f "$file_path" ] || die "${file_var} points to '${file_path}', which does not exist or is not a regular file."
    [ -r "$file_path" ] || die "${file_var} points to '${file_path}', which is not readable by uid $(id -u)."

    local total_bytes non_nul_bytes
    total_bytes="$(wc -c < "$file_path" | tr -d '[:space:]')"
    non_nul_bytes="$(tr -d '\0' < "$file_path" | wc -c | tr -d '[:space:]')"
    if [ "$total_bytes" != "$non_nul_bytes" ]; then
        die "${file_var} ('${file_path}') contains NUL bytes, which are not valid in PostgreSQL GUC values."
    fi

    local nl_count last_hex
    nl_count="$(tr -cd '\n' < "$file_path" | wc -c | tr -d '[:space:]')"
    if [ "$nl_count" -gt 1 ]; then
        die "${file_var} ('${file_path}') contains multiple lines; GUC values must be single-line."
    fi
    if [ "$nl_count" -eq 1 ]; then
        last_hex="$(tail -c 1 "$file_path" | od -An -tx1 | tr -d '[:space:]')"
        if [ "$last_hex" != "0a" ]; then
            die "${file_var} ('${file_path}') contains an embedded newline; GUC values must be single-line."
        fi
    fi

    local val=""
    IFS= read -r -d '' val < "$file_path" || true
    val="${val%$'\n'}"
    val="${val%$'\r'}"
    case "$val" in
        *$'\r'*)
            die "${file_var} ('${file_path}') contains an embedded carriage return; GUC values must be single-line."
            ;;
    esac

    REPLY="$val"
}

# Escape a single-line string for PostgreSQL guc-file.l single-quoted literals.
# Escape backslashes first (\ -> \\), then single quotes (' -> '').
pg_quote_string() {
    local var_name="$1"
    local val="$2"

    case "$val" in
        *$'\n'*|*$'\r'*)
            die "${var_name} contains a newline or carriage return, which is not permitted in PostgreSQL GUC values."
            ;;
    esac

    val="${val//\\/\\\\}"
    val="${val//\'/\'\'}"
    REPLY="'${val}'"
}

format_guc_value() {
    local var_name="$1"
    local guc_type="$2"
    local raw_val="$3"

    case "$guc_type" in
        string)
            pg_quote_string "$var_name" "$raw_val"
            ;;
        int)
            if [[ ! "$raw_val" =~ ^-?[0-9]+$ ]]; then
                die "${var_name} must be an integer (got '${raw_val}')."
            fi
            REPLY="$raw_val"
            ;;
        bool)
            local lower="${raw_val,,}"
            case "$lower" in
                on|off|true|false|yes|no|1|0)
                    REPLY="$lower"
                    ;;
                *)
                    die "${var_name} must be a boolean (on/off/true/false/yes/no/1/0; got '${raw_val}')."
                    ;;
            esac
            ;;
        *)
            die "internal error: unknown GUC type '${guc_type}' for ${var_name}"
            ;;
    esac
}

generate_pg_redis_conf() {
    validate_no_unknown_vars

    mkdir -p /run/postgresql 2>/dev/null || true
    TMP_CONF="$(umask 077 && mktemp /run/postgresql/.pg_redis.conf.XXXXXX)"
    chmod 600 "$TMP_CONF"

    {
        printf '# Auto-generated by /usr/local/bin/pg-redis-entrypoint.sh\n'
        printf '# Precedence: CLI -c flags > ALTER SYSTEM > PG_REDIS_* env vars > defaults\n'
        printf "shared_preload_libraries = 'pg_redis_core'\n"
        printf 'max_worker_processes = 16\n'
    } > "$TMP_CONF"

    local has_bind_address=0
    local has_port=0
    local has_database=0
    local explicit_env_count=0

    local spec env_name rest guc_name guc_type file_var
    local has_direct has_file raw_val
    for spec in "${GUC_SPECS[@]}"; do
        env_name="${spec%%:*}"
        rest="${spec#*:}"
        guc_name="${rest%%:*}"
        guc_type="${rest#*:}"
        file_var="${env_name}_FILE"

        has_direct=0
        has_file=0
        if [ "${!env_name+x}" = "x" ]; then
            has_direct=1
        fi
        if [ "${!file_var+x}" = "x" ]; then
            has_file=1
        fi

        if [ "$has_direct" -eq 1 ] && [ "$has_file" -eq 1 ]; then
            die "both ${env_name} and ${file_var} are set (they are mutually exclusive)."
        fi
        if [ "$has_direct" -eq 0 ] && [ "$has_file" -eq 0 ]; then
            continue
        fi

        explicit_env_count=$((explicit_env_count + 1))

        if [ "$has_file" -eq 1 ]; then
            read_value_from_file "$file_var" "${!file_var}"
            raw_val="$REPLY"
            format_guc_value "$file_var" "$guc_type" "$raw_val"
        else
            raw_val="${!env_name}"
            format_guc_value "$env_name" "$guc_type" "$raw_val"
        fi

        printf '%s = %s\n' "$guc_name" "$REPLY" >> "$TMP_CONF"

        case "$guc_name" in
            pg_redis.bind_address) has_bind_address=1 ;;
            pg_redis.port)         has_port=1 ;;
            pg_redis.database)     has_database=1 ;;
        esac
    done

    # Emit historical image defaults only when not overridden via PG_REDIS_*.
    if [ "$has_bind_address" -eq 0 ]; then
        printf "pg_redis.bind_address = '0.0.0.0'\n" >> "$TMP_CONF"
    fi
    if [ "$has_port" -eq 0 ]; then
        printf 'pg_redis.port = 6379\n' >> "$TMP_CONF"
    fi
    if [ "$has_database" -eq 0 ]; then
        printf "pg_redis.database = 'postgres'\n" >> "$TMP_CONF"
    fi

    if [ "$(id -u)" = '0' ]; then
        chown postgres:postgres "$TMP_CONF"
    fi
    mv -f "$TMP_CONF" "$CONF_FILE"
    TMP_CONF=""

    # On container restart with an existing $PGDATA (including volumes created
    # before this entrypoint existed), ensure postgresql.conf includes our file.
    local pgdata="${PGDATA:-/var/lib/postgresql/data}"
    local pg_conf="${pgdata}/postgresql.conf"
    if [ -f "$pg_conf" ] && ! grep -Fq "$INCLUDE_LINE" "$pg_conf"; then
        if [ -w "$pg_conf" ]; then
            printf '\n# Managed by pg-redis-entrypoint.sh\n%s\n' "$INCLUDE_LINE" >> "$pg_conf"
        elif [ "$explicit_env_count" -gt 0 ]; then
            printf "pg-redis-entrypoint: WARNING: '%s' is not writable and does not contain \"%s\"; PG_REDIS_* settings may not be applied.\n" \
                "$pg_conf" "$INCLUDE_LINE" >&2
        fi
    fi

    # Scrub PG_REDIS_* (especially PG_REDIS_REQUIREPASS) from postgres's environment.
    local v
    for v in "${!PG_REDIS_@}"; do
        unset "$v"
    done
}

# Only generate config when launching the PostgreSQL server (not psql, bash, --version, etc.).
if [ "$#" -eq 0 ] || { { [ "${1:0:1}" = '-' ] || [ "$1" = 'postgres' ]; } && ! _pg_want_help "$@"; }; then
    generate_pg_redis_conf
fi

exec /usr/local/bin/docker-entrypoint.sh "$@"
