# Shared target selection for host-side backup, restore and health checks.

load_matrixone_config() {
    # Only unset inputs inherit .env or defaults. Preserve empty overrides so
    # validation sees them before a client can connect to a different target.
    local host port user password database prefix
    if [[ ${MATRIXONE_HOST+x} ]]; then host="$MATRIXONE_HOST"; fi
    if [[ ${MATRIXONE_PORT+x} ]]; then port="$MATRIXONE_PORT"; fi
    if [[ ${MATRIXONE_USER+x} ]]; then user="$MATRIXONE_USER"; fi
    if [[ ${MATRIXONE_PASSWORD+x} ]]; then password="$MATRIXONE_PASSWORD"; fi
    if [[ ${ASTRA_DATABASE+x} ]]; then database="$ASTRA_DATABASE"; fi
    if [[ ${ASTRA_DATABASE_PREFIX+x} ]]; then prefix="$ASTRA_DATABASE_PREFIX"; fi
    if [[ -f .env ]]; then
        source ./.env
    fi
    DB_HOST="${host-${MATRIXONE_HOST-localhost}}"
    DB_PORT="${port-${MATRIXONE_PORT-6001}}"
    DB_USER="${user-${MATRIXONE_USER-root}}"
    DB_PASSWORD="${password-${MATRIXONE_PASSWORD-}}"
    DB_NAME="${prefix-${ASTRA_DATABASE_PREFIX-}}${database-${ASTRA_DATABASE-astra_runtime}}"
    local LC_ALL=C
    if (( ${#DB_NAME} < 1 || ${#DB_NAME} > 64 )); then
        echo "Error: the effective MatrixOne database name must be 1 to 64 bytes." >&2
        return 1
    fi
    if [[ -z "$DB_HOST" || -z "$DB_USER" || -z "$DB_PASSWORD" ]]; then
        echo "Error: MATRIXONE_HOST, MATRIXONE_USER and MATRIXONE_PASSWORD must be nonempty." >&2
        return 1
    fi
    if [[ ! "$DB_PORT" =~ ^[1-9][0-9]{0,4}$ ]] || (( DB_PORT > 65535 )); then
        echo "Error: MATRIXONE_PORT must be a TCP port from 1 to 65535." >&2
        return 1
    fi
}

# Only a local daemon publishing the requested loopback endpoint can stand
# in for a missing host client. A Compose service label alone is insufficient.
compose_matrixone_client() {
    local client="$1" endpoint="${DOCKER_HOST:-}" ids id ports match=""
    [[ "$DB_HOST" == localhost || "$DB_HOST" == 127.0.0.1 ]] || return 1
    command -v docker >/dev/null || return 1
    if [[ -z "$endpoint" ]]; then
        endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}') || return 1
    fi
    [[ "$endpoint" == unix:///* ]] || return 1
    local -a daemon=(docker --host "$endpoint")
    ids=$("${daemon[@]}" ps --filter label=com.docker.compose.service=matrixone --format '{{.ID}}') || return 1
    while read -r id; do
        [[ -n "$id" ]] || continue
        ports=$("${daemon[@]}" port "$id" 6001/tcp 2>/dev/null) || continue
        if grep -Fxq -e "127.0.0.1:$DB_PORT" -e "0.0.0.0:$DB_PORT" <<< "$ports"; then
            [[ -z "$match" ]] || return 1
            match="$id"
        fi
    done <<< "$ids"
    [[ -n "$match" ]] || return 1
    DB_CLIENT=("${daemon[@]}" exec -i -e MYSQL_PWD "$match" "$client" --protocol=TCP -h127.0.0.1 -P6001 "-u$DB_USER")
}

select_matrixone_client() {
    local client="$1"
    if command -v "$client" >/dev/null; then
        DB_CLIENT=("$client" --protocol=TCP "-h$DB_HOST" "-P$DB_PORT" "-u$DB_USER")
    elif ! compose_matrixone_client "$client"; then
        echo "Error: cannot verify a single local Compose mapping for $DB_HOST:$DB_PORT. Install $client to connect directly." >&2
        return 1
    fi
}
