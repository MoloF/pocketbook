#!/bin/sh
# Checks the kind stand that make infra-up has raised, and returns 0 only
# when every check passes. Each check prints one line; a failed one says
# what it found, and the command goes on to the next, so one run names
# every broken thing.
#
# kubectl runs inside the node of kind, as make infra-up asks it whether the
# node is ready: the machine needs no kubectl of its own. The tools of Kafka
# and of PostgreSQL run in their pods.
#
# Usage: infra/check.sh [cluster] [port of web-proxy on the host], from the
# root of the repository.
set -u

cluster=${1:-pocketbook}
proxy_port=${2:-8000}
node="$cluster-control-plane"
failed=0

k() { docker exec -i "$node" kubectl --kubeconfig=/etc/kubernetes/admin.conf "$@"; }

ok() { echo "check: $1: ok"; }
fail() {
	echo "check: FAILED $1: $2"
	failed=1
}

# The namespaces of the stand, and the pods kind runs for itself, which the
# stand does not configure.
namespaces="operators data observability pocketbook"
system="kube-system local-path-storage"

# --- pods --------------------------------------------------------------------

# Every pod that runs is ready and has never restarted; a finished pod, the
# initdb job of CloudNativePG, is passed by.
not_ready=$(k get pods -A -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name} {.status.phase} {.status.containerStatuses[*].ready} {.status.containerStatuses[*].restartCount}{"\n"}{end}' |
	awk '$2 != "Succeeded" { for (i = 3; i <= NF; i++) if ($i == "false" || ($i ~ /^[0-9]+$/ && $i > 0)) { print $1; break } }')
if [ -z "$not_ready" ]; then ok "pods ready, no restarts"; else fail "pods ready, no restarts" "$(echo $not_ready)"; fi

# Every container outside the system namespaces states its own requests and
# limits of CPU and memory, the containers before the main one too: none
# runs with nothing, nor with the defaults the limit range of its namespace
# gives a container that states nothing.
unbounded=$(
	for ns in $(k get namespaces -o jsonpath='{.items[*].metadata.name}'); do
		case " $system " in (*" $ns "*) continue ;; esac
		defaults=$(k get limitrange containers -n "$ns" -o jsonpath='{.spec.limits[0].defaultRequest.cpu}/{.spec.limits[0].defaultRequest.memory}/{.spec.limits[0].default.cpu}/{.spec.limits[0].default.memory}' 2>/dev/null)
		k get pods -n "$ns" -o jsonpath='{range .items[*]}{range .spec.initContainers[*]}{.name} {.resources.requests.cpu}/{.resources.requests.memory}/{.resources.limits.cpu}/{.resources.limits.memory}{"\n"}{end}{range .spec.containers[*]}{.name} {.resources.requests.cpu}/{.resources.requests.memory}/{.resources.limits.cpu}/{.resources.limits.memory}{"\n"}{end}{end}' |
			awk -v ns="$ns" -v defaults="${defaults:-none}" '$2 ~ /^\/|\/\/|\/$/ || $2 == defaults { print ns "/" $1 }'
	done)
if [ -z "$unbounded" ]; then ok "requests and limits of its own on every container"; else fail "requests and limits of its own on every container" "$(echo $unbounded)"; fi

missing=""
for ns in $namespaces; do
	k get resourcequota budget -n "$ns" >/dev/null 2>&1 || missing="$missing $ns/resourcequota"
	k get limitrange containers -n "$ns" >/dev/null 2>&1 || missing="$missing $ns/limitrange"
done
if [ -z "$missing" ]; then ok "quota and limit range in every namespace"; else fail "quota and limit range in every namespace" "$missing"; fi

# No process of the namespace pocketbook gets a token of the API.
tokens=$(k get pods -n pocketbook -o jsonpath='{range .items[*]}{.metadata.name} {.spec.automountServiceAccountToken}{"\n"}{end}' | awk '$2 != "false" { print $1 }')
if [ -z "$tokens" ]; then ok "no token of the API in pocketbook"; else fail "no token of the API in pocketbook" "$(echo $tokens)"; fi

# --- network -----------------------------------------------------------------

# Probe pods knock at a port and say whether it opened: a pod with no name
# of a process and one of BFF at the gRPC of wallet-service, one of
# wallet-service at PostgreSQL and at PgBouncer. The open ports show that a
# refusal is the policies' and not a closed port. A probe is never ready,
# so one that carries the name of a process stays out of its Service. The
# image of web-proxy has nc.
image=$(k get deployment web-proxy -n pocketbook -o jsonpath='{.spec.template.spec.containers[0].image}')
wallet_grpc=$(k get service wallet -n pocketbook -o jsonpath='{.spec.ports[?(@.name=="grpc")].port}')
postgres_port=$(k get service postgres -n data -o jsonpath='{.spec.ports[0].port}')
pgbouncer_port=$(k get service pgbouncer -n data -o jsonpath='{.spec.ports[0].port}')
probe_start() {
	name=$1 label=$2 address=$3 port=$4
	k apply -f - >/dev/null <<MANIFEST
apiVersion: v1
kind: Pod
metadata:
  name: $name
  namespace: pocketbook
  labels: {check.pocketbook/probe: "true"${label:+, app.kubernetes.io/name: $label}}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  containers:
    - name: probe
      image: $image
      imagePullPolicy: Never
      command: [sh, -c, 'if nc -z -w 3 $address $port; then echo open; else echo refused; fi']
      readinessProbe: {exec: {command: ["false"]}}
MANIFEST
}
probe_result() {
	k wait pod "$1" -n pocketbook --for=jsonpath='{.status.phase}'=Succeeded --timeout=60s >/dev/null 2>&1
	k logs "$1" -n pocketbook 2>/dev/null | tail -1
	k delete pod "$1" -n pocketbook --wait=false >/dev/null 2>&1
}
probe_start check-stranger "" wallet "$wallet_grpc"
probe_start check-bff bff wallet "$wallet_grpc"
probe_start check-postgres wallet postgres.data "$postgres_port"
probe_start check-pgbouncer wallet pgbouncer.data "$pgbouncer_port"
stranger=$(probe_result check-stranger)
caller=$(probe_result check-bff)
postgres=$(probe_result check-postgres)
pgbouncer=$(probe_result check-pgbouncer)
if [ "$stranger" = refused ] && [ "$caller" = open ]; then
	ok "only BFF reaches the gRPC of wallet-service"
else
	fail "only BFF reaches the gRPC of wallet-service" "a pod of no process: ${stranger:-no answer}; a pod of BFF: ${caller:-no answer}"
fi
if [ "$postgres" = refused ] && [ "$pgbouncer" = open ]; then
	ok "wallet-service reaches PgBouncer, not PostgreSQL"
else
	fail "wallet-service reaches PgBouncer, not PostgreSQL" "PostgreSQL: ${postgres:-no answer}; PgBouncer: ${pgbouncer:-no answer}"
fi

# --- PostgreSQL --------------------------------------------------------------

sql() { k exec -i -n data svc/postgres -c postgres -- psql --username postgres --dbname pocketbook --no-align --tuples-only --command "$1"; }

fsync=$(sql 'SHOW fsync')
if [ "$fsync" = off ]; then ok "PostgreSQL without fsync"; else fail "PostgreSQL without fsync" "fsync is ${fsync:-unknown}"; fi

# Every role that logs in has its own limit. The operator makes two roles
# that do not: streaming_replica, which logs in only by the operator's
# certificate, and cnpg_metrics_exporter, which logs in only on the local
# socket of the instance, by peer.
unlimited=$(sql "SELECT string_agg(rolname, ' ') FROM pg_roles WHERE rolcanlogin AND NOT rolsuper AND rolconnlimit < 0 AND rolname NOT IN ('streaming_replica', 'cnpg_metrics_exporter')")
if [ -z "$unlimited" ]; then ok "a connection limit on every role"; else fail "a connection limit on every role" "no limit: $unlimited"; fi

# --- PgBouncer and Redis -----------------------------------------------------

# The numbers PgBouncer and Redis run with are those of the files of the
# compose stand, which kind mounts.
ini=deploy/compose/pgbouncer/pgbouncer.ini
want_clients=$(sed -n 's/^max_client_conn = //p' "$ini")
want_pools=$(sed -n 's/^\([a-z_]*\) = host=postgres .* pool_size=\([0-9]*\) .*/\1=\2/p' "$ini" | sort | tr '\n' ' ')
console() {
	k exec -i -n data deploy/pgbouncer -- sh -c \
		"PGPASSWORD=\"\$PGBOUNCER_STATS_PASSWORD\" psql --host 127.0.0.1 --port 6432 --username pgbouncer_stats --dbname pgbouncer --no-align --tuples-only --command '$1'"
}
# Columns by |: an empty one, force_user of an alias, must keep its place.
got_clients=$(console 'SHOW CONFIG' | awk -F '|' '$1 == "max_client_conn" { print $2 }')
got_pools=$(console 'SHOW DATABASES' | awk -F '|' '$1 != "pgbouncer" { print $1 "=" $6 }' | sort | tr '\n' ' ')
if [ "$got_clients" = "$want_clients" ] && [ "$got_pools" = "$want_pools" ]; then
	ok "PgBouncer as the compose stand"
else
	fail "PgBouncer as the compose stand" "max_client_conn $got_clients, pools $got_pools; want $want_clients, $want_pools"
fi

conf=deploy/compose/redis/redis.conf
redis() { k exec -i -n data deploy/redis -- sh -c "redis-cli --user admin --pass \"\$ADMIN_REDIS_PASSWORD\" --no-auth-warning CONFIG GET $1 | tail -1"; }
want_maxclients=$(sed -n 's/^maxclients //p' "$conf")
want_maxmemory=$(($(sed -n 's/^maxmemory \([0-9]*\)mb$/\1/p' "$conf") * 1024 * 1024))
got_maxclients=$(redis maxclients)
got_maxmemory=$(redis maxmemory)
if [ "$got_maxclients" = "$want_maxclients" ] && [ "$got_maxmemory" = "$want_maxmemory" ]; then
	ok "Redis as the compose stand"
else
	fail "Redis as the compose stand" "maxclients $got_maxclients, maxmemory $got_maxmemory; want $want_maxclients, $want_maxmemory"
fi

# --- Kafka -------------------------------------------------------------------

# The tools of the broker's image, as a user of the stand with its password
# from the Secret the user operator reads.
broker="kafka-dual-role-0"
bootstrap="kafka-kafka-bootstrap:9092"
password() { k get secret "kafka-user-$1" -n data -o jsonpath='{.data.password}' | base64 -d; }
signin() {
	printf 'security.protocol=SASL_PLAINTEXT\nsasl.mechanism=SCRAM-SHA-512\nsasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="%s" password="%s";\n' "$1" "$(password "$1")" |
		k exec -i -n data "$broker" -c kafka -- sh -c "cat > /tmp/$1.properties"
}
kafka() {
	user=$1 tool=$2
	shift 2
	k exec -i -n data "$broker" -c kafka -- "/opt/kafka/bin/$tool" --bootstrap-server "$bootstrap" --command-config "/tmp/$user.properties" "$@"
}
signin stand
signin wallet

# The topics are those of the table, each with its partitions and its
# cleanup policy; the broker leaves out a policy that is its default,
# delete.
table=infra/stand.yaml
partitions=$(sed -n 's/^  partitions: //p' "$table")
want_topics=$(sed -n '/^  topics:$/,/^$/p' "$table" | sed -n "s/^    \([a-z.]*\): {cleanup.policy: \([a-z]*\).*/\1 $partitions \2/p" | sort)
got_topics=$(kafka stand kafka-topics.sh --describe --exclude-internal 2>/dev/null | awk '
	$1 == "Topic:" && /PartitionCount:/ {
		count = ""; policy = "delete"
		for (i = 1; i < NF; i++) if ($i == "PartitionCount:") count = $(i + 1)
		if (match($0, /cleanup\.policy=[a-z]+/)) policy = substr($0, RSTART + 15, RLENGTH - 15)
		print $2, count, policy
	}' | sort)
if [ -n "$want_topics" ] && [ "$got_topics" = "$want_topics" ]; then
	ok "the topics of the table"
else
	fail "the topics of the table" "the broker has: $(echo $got_topics); the table: $(echo $want_topics)"
fi

# A service reaches only its own topics.
refused=$(echo probe | kafka wallet kafka-console-producer.sh --topic feed.odds --command-property request.timeout.ms=10000 2>&1 | grep -c -i 'not authorized to access topics\|TOPIC_AUTHORIZATION_FAILED')
if [ "$refused" -gt 0 ]; then ok "wallet-service refused on feed.odds"; else fail "wallet-service refused on feed.odds" "the write was not refused"; fi

# Every group of the services in the table is stable with members: the
# consumers by their names, the readers of a copy by the prefixes of their
# names. Two prefixes name no group that stays: line-service reads its
# topic back at a start and leaves, and the stand reads only for a run.
states=$(kafka stand kafka-consumer-groups.sh --describe --all-groups --state 2>/dev/null | awk 'NF >= 5 && $1 != "GROUP" { print $1, $(NF - 1), $NF }')
names() { sed -n "/^  users:/,/^  quotas:/s/^      $1: \[\(.*\)\]$/\1/p" "$table" | tr ',' ' '; }
unstable=""
for group in $(names groups); do
	echo "$states" | awk -v g="$group" '$1 == g && $2 == "Stable" && $3 > 0 { found = 1 } END { exit !found }' || unstable="$unstable $group"
done
for prefix in $(names group_prefixes); do
	case $prefix in line-restore- | stand-) continue ;; esac
	echo "$states" | awk -v p="$prefix" 'index($1, p) == 1 && $2 == "Stable" && $3 > 0 { found = 1 } END { exit !found }' || unstable="$unstable $prefix*"
done
if [ -z "$unstable" ]; then ok "every group stable with members"; else fail "every group stable with members" "not stable:$unstable"; fi

# The passwords leave the broker's pod with the check.
k exec -i -n data "$broker" -c kafka -- rm -f /tmp/stand.properties /tmp/wallet.properties

# --- through web-proxy -------------------------------------------------------

for host in brand-a.localhost brand-b.localhost bo.localhost; do
	code=$(curl --silent --max-time 10 --output /dev/null --write-out '%{http_code}' --header "Host: $host:$proxy_port" "http://127.0.0.1:$proxy_port/")
	if [ "$code" = 200 ]; then ok "a page of $host"; else fail "a page of $host" "HTTP $code"; fi
done

# A player of Brand A signs up, signs in and reads the balance through the
# API; the tokens come in the body and go back as a bearer.
brand=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa
email="check-$(date +%s)@example.com"
secret="check-$(date +%s)-password"
site="http://brand-a.localhost:$proxy_port"
api() { curl --silent --max-time 10 --header "Origin: $site" --header 'Content-Type: application/json' \
	--resolve "brand-a.localhost:$proxy_port:127.0.0.1" "$@"; }
signup=$(api --output /dev/null --write-out '%{http_code}' --header "Idempotency-Key: $(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')" \
	--data "{\"brand_id\":\"$brand\",\"full_name\":\"Check Of The Stand\",\"email\":\"$email\",\"currency\":\"EUR\",\"password\":\"$secret\"}" \
	"$site/api/signup")
token=$(api --data "{\"brand_id\":\"$brand\",\"email\":\"$email\",\"password\":\"$secret\"}" "$site/api/signin" |
	sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
balance=$(api --output /dev/null --write-out '%{http_code}' --header "Authorization: Bearer $token" "$site/api/balance")
if [ "$signup" = 201 ] && [ -n "$token" ] && [ "$balance" = 200 ]; then
	ok "a player through the API"
else
	fail "a player through the API" "sign-up HTTP $signup, sign-in token ${token:+given}${token:-missing}, balance HTTP $balance"
fi

# What the smoke wrote leaves the outboxes within half a minute.
pending=""
for attempt in $(seq 30); do
	pending=$(sql "SELECT concat_ws(' ', (SELECT 'wallet=' || count(*) FROM wallet.outbox_events WHERE published_at IS NULL HAVING count(*) > 0), (SELECT 'settlement=' || count(*) FROM settlement.outbox_events WHERE published_at IS NULL HAVING count(*) > 0), (SELECT 'player=' || count(*) FROM player.outbox_events WHERE published_at IS NULL HAVING count(*) > 0))")
	[ -z "$pending" ] && break
	sleep 1
done
if [ -z "$pending" ]; then ok "the outboxes empty after the smoke"; else fail "the outboxes empty after the smoke" "unpublished after 30 s: $pending"; fi

if [ "$failed" -ne 0 ]; then
	echo "check: the stand has failed checks"
	exit 1
fi
echo "check: the stand passes every check"
