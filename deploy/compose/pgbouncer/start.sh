#!/bin/sh
# Starts the PgBouncer of the stand. PgBouncer takes the passwords of its
# users from a file, the auth_file of pgbouncer.ini, and nothing from its
# environment, while the passwords live in .env. So the script writes that
# file from the environment of the container and then becomes PgBouncer.
#
# Four users: wallet, settlement and player, the roles of wallet-service,
# settlement-service and player-service, each with the password the role has
# in PostgreSQL,
# which PgBouncer also logs in to PostgreSQL with; and pgbouncer_stats, the
# account of the console of statistics, which exists in PgBouncer only.
#
# The containers of the tests start PgBouncer with this same script.
set -eu

auth_file=/var/run/pgbouncer/userlist.txt

# A name and a password go into the file in double quotes, with a quote in
# them doubled. The value reaches sed on its standard input, never on a
# command line, where ps would show it.
quote() {
	printf '"%s"' "$(printf '%s' "$1" | sed 's/"/""/g')"
}

umask 077
{
	printf '%s %s\n' "$(quote wallet)" "$(quote "${WALLET_POSTGRES_PASSWORD:?}")"
	printf '%s %s\n' "$(quote settlement)" "$(quote "${SETTLEMENT_POSTGRES_PASSWORD:?}")"
	printf '%s %s\n' "$(quote player)" "$(quote "${PLAYER_POSTGRES_PASSWORD:?}")"
	printf '%s %s\n' "$(quote pgbouncer_stats)" "$(quote "${PGBOUNCER_STATS_PASSWORD:?}")"
} >"$auth_file"

# PgBouncer has the file now and no use for the passwords themselves.
unset WALLET_POSTGRES_PASSWORD SETTLEMENT_POSTGRES_PASSWORD PLAYER_POSTGRES_PASSWORD PGBOUNCER_STATS_PASSWORD
exec pgbouncer /etc/pgbouncer/pgbouncer.ini
