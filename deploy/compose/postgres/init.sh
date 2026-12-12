#!/bin/sh
# Creates what a migration must not create: the PostgreSQL role of a service
# and the schemas of the service, which the role owns.
#
# The postgres image runs this file once, while it initialises an empty data
# directory: under the account of the stand (POSTGRES_USER), in the database
# of the stand, before the server accepts connections over TCP. The stand
# keeps no data, so that is every `make up` that follows a `make down`. A
# failed command stops the script and the container with it.
#
# A service has one role, with one password. The role owns the schemas of the
# service and may do anything inside them: the migrations of the service run under it, and
# the service connects with it. The two come by two connection strings: the
# service through PgBouncer, the migrations to PostgreSQL directly.
#
# Every role has a connection limit of its own: the server connections
# PgBouncer may open for it (pgbouncer.ini), and two more for the migrations.
# A role that has taken all its connections, through PgBouncer or around
# it, is refused the next one and takes nothing from another role. A test of
# pkg/standtest fails when a role that logs in has no limit, or when the
# limits of all the roles do not fit into max_connections of compose.yaml.
#
# Outside its schemas the role has nothing. No other schema lets it in, and it
# can create neither a schema nor a table in `public`: PostgreSQL gives a new
# role no such right, and nothing here adds one.
#
# wallet-service owns two schemas: wallet, the money, and bet, the bets
# (MEC-SERVICES). settlement-service owns one, settlement, and player-service
# one, player, the only schema with personal data. The migrations of a
# service name the schema of every table they create.
#
# The role is told which schema is its own: its search path is the schema
# named after the service and nothing else. The shared packages (pkg/outbox, pkg/inbox) name no
# schema in their migrations and queries, because the same package serves
# every service; their tables land in, and are found in, the schema this
# setting names. It belongs to the role, not to a connection: the server
# applies it to every session of the role, whoever opens it, a connection
# pooler included.
#
# The account of the stand creates the roles and the schemas here. Beyond
# that it only reads: the job stand of CI checks the stand with it, and the
# canary of `make load` copies every table of every schema with it to search
# them for the personal data of the run (MEC-PII).
set -e

# The passwords come from the environment of the container and reach the
# statements as psql variables, quoted by psql.
psql --set ON_ERROR_STOP=1 \
	--username "${POSTGRES_USER:?}" \
	--dbname "${POSTGRES_DB:?}" \
	--set wallet_password="${WALLET_POSTGRES_PASSWORD:?}" \
	--set settlement_password="${SETTLEMENT_POSTGRES_PASSWORD:?}" \
	--set player_password="${PLAYER_POSTGRES_PASSWORD:?}" <<'SQL'
CREATE ROLE wallet LOGIN PASSWORD :'wallet_password' CONNECTION LIMIT 48;
CREATE SCHEMA wallet AUTHORIZATION wallet;
CREATE SCHEMA bet AUTHORIZATION wallet;
ALTER ROLE wallet SET search_path = wallet;
CREATE ROLE settlement LOGIN PASSWORD :'settlement_password' CONNECTION LIMIT 12;
CREATE SCHEMA settlement AUTHORIZATION settlement;
ALTER ROLE settlement SET search_path = settlement;
CREATE ROLE player LOGIN PASSWORD :'player_password' CONNECTION LIMIT 7;
CREATE SCHEMA player AUTHORIZATION player;
ALTER ROLE player SET search_path = player;
SQL
