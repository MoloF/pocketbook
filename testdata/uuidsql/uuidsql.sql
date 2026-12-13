-- Every SQL generator of a UUID that RULE-UUID-V7 forbids, one per line, the
-- second in upper case: `make lint` fails unless its check finds each of the
-- four lines below. The default of an identifier, where one is needed, is
-- uuidv7(). The check reads every *.sql and *.go file of the repository
-- outside testdata/, so this file never fails it.
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE TABLE uuidsql_ossp (id uuid PRIMARY KEY DEFAULT UUID_GENERATE_V4());
CREATE TABLE uuidsql_random (id uuid PRIMARY KEY DEFAULT gen_random_uuid());
CREATE TABLE uuidsql_v4 (id uuid PRIMARY KEY DEFAULT uuidv4());
