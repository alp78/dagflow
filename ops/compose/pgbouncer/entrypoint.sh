#!/usr/bin/env bash
set -euo pipefail

{
echo "[databases]"
if [ -n "${PGBOUNCER_DATABASES:-}" ]; then
  IFS=';' read -ra DB_ENTRIES <<< "$PGBOUNCER_DATABASES"
  for entry in "${DB_ENTRIES[@]}"; do
    dbname="${entry%%=*}"
    target="${entry#*=}"
    if [ "$dbname" = "$target" ]; then
      target="$dbname"
    fi
    echo "${dbname}=host=${POSTGRES_HOST} port=${POSTGRES_PORT} dbname=${target}"
  done
else
  echo "${POSTGRES_DB}=host=${POSTGRES_HOST} port=${POSTGRES_PORT} dbname=${POSTGRES_DB}"
fi

cat <<BOUNCER

[pgbouncer]
listen_addr = 0.0.0.0
listen_port = 6432
unix_socket_dir = /var/run/pgbouncer
auth_type = plain
auth_file = /etc/pgbouncer/userlist.txt
admin_users = ${POSTGRES_USER}
pool_mode = ${PGBOUNCER_POOL_MODE}
max_client_conn = ${PGBOUNCER_MAX_CLIENT_CONN}
default_pool_size = ${PGBOUNCER_DEFAULT_POOL_SIZE}
server_reset_query = DISCARD ALL
ignore_startup_parameters = extra_float_digits
BOUNCER
} >/etc/pgbouncer/pgbouncer.ini

cat >/etc/pgbouncer/userlist.txt <<EOF
"${POSTGRES_USER}" "${POSTGRES_PASSWORD}"
EOF

exec pgbouncer /etc/pgbouncer/pgbouncer.ini
