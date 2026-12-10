#!/bin/sh
# Creates what a migration must not create: the PostgreSQL role of a service
# and the schema of the service, which the role owns.
#
# The postgres image runs this file once, while it initialises an empty data
# directory: under the account of the stand (POSTGRES_USER), in the database
# of the stand, before the server accepts connections over TCP. The stand
# keeps no data, so that is every `make up` that follows a `make down`. A
# failed command stops the script and the container with it.
#
# A service has one role, with one password. The role owns the schema and
# may do anything inside it: the migrations of the service run under it, and
# the service connects with it, by the same connection string.
#
# Outside its schema the role has nothing. No other schema lets it in, and it
# can create neither a schema nor a table in `public`: PostgreSQL gives a new
# role no such right, and nothing here adds one.
#
# The role is told which schema is its own: its search path is that schema
# and nothing else. The shared packages (pkg/outbox, pkg/inbox) name no
# schema in their migrations and queries, because the same package serves
# every service; their tables land in, and are found in, the schema this
# setting names. It belongs to the role, not to a connection: the server
# applies it to every session of the role, whoever opens it, a connection
# pooler included.
#
# The account of the stand creates the roles and the schemas here and is
# used for nothing else.
set -e

# The password comes from the environment of the container and reaches the
# statement as a psql variable, quoted by psql.
psql --set ON_ERROR_STOP=1 \
	--username "${POSTGRES_USER:?}" \
	--dbname "${POSTGRES_DB:?}" \
	--set wallet_password="${WALLET_POSTGRES_PASSWORD:?}" <<'SQL'
CREATE ROLE wallet LOGIN PASSWORD :'wallet_password';
CREATE SCHEMA wallet AUTHORIZATION wallet;
ALTER ROLE wallet SET search_path = wallet;
SQL
