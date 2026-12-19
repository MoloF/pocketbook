#!/bin/sh
# Checks the kind stand that make infra-up has raised, and returns 0 only
# when every check passes. Each check prints one line; a failed one says
# what it found, and the command goes on to the next, so one run names
# every broken thing. An answer that could not be read is a failure, never
# an empty list of problems.
#
# kubectl runs inside the node of kind, as make infra-up asks it whether the
# node is ready: the machine needs no kubectl of its own. The tools of Kafka
# and of PostgreSQL run in their pods.
#
# Usage: infra/check.sh [cluster] [ports on the host of web-proxy, Grafana,
# Prometheus and Alertmanager], from the root of the repository.
set -u

cluster=${1:-pocketbook}
proxy_port=${2:-8000}
grafana_port=${3:-3000}
prometheus_port=${4:-9090}
alertmanager_port=${5:-9093}
node="$cluster-control-plane"
table=infra/stand.yaml
failed=0

k() { docker exec -i "$node" kubectl --kubeconfig=/etc/kubernetes/admin.conf "$@"; }

ok() { echo "check: $1: ok"; }
fail() {
	echo "check: FAILED $1: $2"
	failed=1
}

# The namespaces of the stand, and those of the pods kind runs for itself,
# which the stand does not configure.
namespaces="operators data observability pocketbook"
system="kube-system local-path-storage"

# What a run leaves behind: its probe pods, and the files with the passwords
# of Kafka in the broker's pod. They go when the run ends, however it ends,
# and those of a run that was killed go before this one starts: a probe of
# the same name would answer with its old log.
broker="kafka-dual-role-0"
cleanup() {
	k delete pods --all-namespaces --selector check.pocketbook/probe=true --ignore-not-found --wait=true >/dev/null 2>&1
	k exec -n data "$broker" -c kafka -- rm -f /tmp/check-stand.properties /tmp/check-wallet.properties >/dev/null 2>&1
}
trap cleanup EXIT
trap 'exit 130' INT TERM
cleanup

# --- pods --------------------------------------------------------------------

# Every pod runs with all its containers ready, or has finished, as the
# initdb job of CloudNativePG; none of the stand has restarted. The pods of
# kind restart on a slow machine, when the scheduler or the controller
# manager loses its lease, and only their readiness counts.
name="pods running and ready, none of the stand restarted"
# A line a pod: its name, its phase, the readiness of each container, a
# semicolon, the restarts of each.
pod_line='{.metadata.namespace}/{.metadata.name} {.status.phase} {.status.containerStatuses[*].ready}'
pod_line="$pod_line ; {.status.containerStatuses[*].restartCount}"
if pods=$(k get pods --all-namespaces -o jsonpath="{range .items[*]}$pod_line{\"\\n\"}{end}") && [ -n "$pods" ]; then
	not_ready=$(echo "$pods" | awk -v systems=" $system " '
		$2 == "Succeeded" { next }
		{
			split($1, at, "/")
			own = index(systems, " " at[1] " ") == 0
			bad = $2 != "Running"
			containers = 0
			counts = 0
			for (i = 3; i <= NF; i++) {
				if ($i == ";") { counts = 1; continue }
				if (!counts) { containers++; if ($i != "true") bad = 1 }
				else if (own && $i != "0") bad = 1
			}
			if (bad || containers == 0) print $1
		}')
	if [ -z "$not_ready" ]; then ok "$name"; else fail "$name" "$(echo $not_ready)"; fi
else
	fail "$name" "the pods could not be read"
fi

# Every container outside the system namespaces states its own requests and
# limits of CPU and memory, the containers before the main one too: none
# runs with nothing, nor with the defaults the limit range of its namespace
# gives a container that states nothing.
name="requests and limits of its own on every container"
# A line a container: its name, then its requests and limits of CPU and of
# memory, as cpu/memory/cpu/memory.
container='{.name} {.resources.requests.cpu}/{.resources.requests.memory}'
container="$container/{.resources.limits.cpu}/{.resources.limits.memory}{\"\\n\"}"
limits='.spec.limits[0]'
unbounded=""
unread=""
if all=$(k get namespaces -o jsonpath='{.items[*].metadata.name}') && [ -n "$all" ]; then
	for ns in $all; do
		case " $system " in *" $ns "*) continue ;; esac
		defaults=$(k get limitrange containers -n "$ns" 2>/dev/null \
			-o jsonpath="{$limits.defaultRequest.cpu}/{$limits.defaultRequest.memory}/{$limits.default.cpu}/{$limits.default.memory}")
		every="{range .spec.initContainers[*]}$container{end}{range .spec.containers[*]}$container{end}"
		if containers=$(k get pods -n "$ns" -o jsonpath="{range .items[*]}$every{end}"); then
			unbounded="$unbounded $(echo "$containers" | awk -v ns="$ns" -v defaults="${defaults:-none}" '
				NF && ($2 ~ /^\/|\/\/|\/$/ || $2 == defaults) { print ns "/" $1 }')"
		else
			unread="$unread $ns"
		fi
	done
else
	unread="the namespaces"
fi
if [ -n "$unread" ]; then
	fail "$name" "not read:$unread"
elif [ -n "$(echo $unbounded)" ]; then
	fail "$name" "$(echo $unbounded)"
else
	ok "$name"
fi

missing=""
for ns in $namespaces; do
	k get resourcequota budget -n "$ns" >/dev/null 2>&1 || missing="$missing $ns/resourcequota"
	k get limitrange containers -n "$ns" >/dev/null 2>&1 || missing="$missing $ns/limitrange"
done
if [ -z "$missing" ]; then ok "quota and limit range in every namespace"; else fail "quota and limit range in every namespace" "$missing"; fi

# No process of the namespace pocketbook gets a token of the API.
name="no token of the API in pocketbook"
if mounts=$(k get pods -n pocketbook -o jsonpath='{range .items[*]}{.metadata.name} {.spec.automountServiceAccountToken}{"\n"}{end}') && [ -n "$mounts" ]; then
	tokens=$(echo "$mounts" | awk 'NF && $2 != "false" { print $1 }')
	if [ -z "$tokens" ]; then ok "$name"; else fail "$name" "$(echo $tokens)"; fi
else
	fail "$name" "the pods of pocketbook could not be read"
fi

# --- network -----------------------------------------------------------------

# Probe pods knock at a port and say whether it opened. A pod of the
# namespace observability, which no policy holds in, knocks at the gRPC of
# wallet-service: only the policy of wallet-service can refuse it. A pod of
# BFF knocks there too and gets in, so the port is open and the refusal is
# the policy's. A pod of wallet-service knocks at PostgreSQL and at
# PgBouncer. A probe is never ready, so one that carries the name of a
# process stays out of its Service, and asks for little, so the four fit
# beside the stand on the smallest node. The image of web-proxy has nc.
image=$(k get deployment web-proxy -n pocketbook -o jsonpath='{.spec.template.spec.containers[0].image}')
wallet_grpc=$(k get service wallet -n pocketbook -o jsonpath='{.spec.ports[?(@.name=="grpc")].port}')
postgres_port=$(k get service postgres -n data -o jsonpath='{.spec.ports[0].port}')
pgbouncer_port=$(k get service pgbouncer -n data -o jsonpath='{.spec.ports[0].port}')
probe_start() {
	namespace=$1 pod=$2 label=$3 address=$4 port=$5
	k create -f - >/dev/null <<MANIFEST
apiVersion: v1
kind: Pod
metadata:
  name: $pod
  namespace: $namespace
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
      resources: {requests: {cpu: 10m, memory: 16Mi}, limits: {cpu: 100m, memory: 32Mi}}
MANIFEST
}
probe_result() {
	k wait pod "$2" -n "$1" --for=jsonpath='{.status.phase}'=Succeeded --timeout=60s >/dev/null 2>&1
	k logs "$2" -n "$1" 2>/dev/null | tail -1
}
probe_start observability check-stranger "" wallet.pocketbook "$wallet_grpc"
probe_start pocketbook check-bff bff wallet "$wallet_grpc"
probe_start pocketbook check-postgres wallet postgres.data "$postgres_port"
probe_start pocketbook check-pgbouncer wallet pgbouncer.data "$pgbouncer_port"
stranger=$(probe_result observability check-stranger)
caller=$(probe_result pocketbook check-bff)
postgres=$(probe_result pocketbook check-postgres)
pgbouncer=$(probe_result pocketbook check-pgbouncer)
if [ "$stranger" = refused ] && [ "$caller" = open ]; then
	ok "only BFF reaches the gRPC of wallet-service"
else
	fail "only BFF reaches the gRPC of wallet-service" "a pod of observability: ${stranger:-no answer}; a pod of BFF: ${caller:-no answer}"
fi
if [ "$postgres" = refused ] && [ "$pgbouncer" = open ]; then
	ok "wallet-service reaches PgBouncer, not PostgreSQL"
else
	fail "wallet-service reaches PgBouncer, not PostgreSQL" "PostgreSQL: ${postgres:-no answer}; PgBouncer: ${pgbouncer:-no answer}"
fi

# --- PostgreSQL --------------------------------------------------------------

# A query that fails returns non-zero, so its empty answer is not read as
# one with nothing in it.
sql() {
	k exec -i -n data svc/postgres -c postgres -- \
		psql --username postgres --dbname pocketbook --no-align --tuples-only --set ON_ERROR_STOP=1 --command "$1"
}

if fsync=$(sql 'SHOW fsync') && [ "$fsync" = off ]; then ok "PostgreSQL without fsync"; else fail "PostgreSQL without fsync" "fsync is ${fsync:-unknown}"; fi

# Every role that logs in has its own limit. The operator makes two roles
# that do not: streaming_replica, which logs in only by the operator's
# certificate, and cnpg_metrics_exporter, which logs in only on the local
# socket of the instance, by peer. The answer is the count, then the names.
name="a connection limit on every role"
if unlimited=$(sql "SELECT count(*) || ' ' || coalesce(string_agg(rolname, ' '), '') FROM pg_roles
	WHERE rolcanlogin AND NOT rolsuper AND rolconnlimit < 0 AND rolname NOT IN ('streaming_replica', 'cnpg_metrics_exporter')"); then
	if [ "${unlimited%% *}" = 0 ]; then ok "$name"; else fail "$name" "no limit: ${unlimited#* }"; fi
else
	fail "$name" "the roles could not be read"
fi

# --- PgBouncer and Redis -----------------------------------------------------

# The numbers PgBouncer and Redis run with are those of the files of the
# compose stand, which kind mounts.
ini=deploy/compose/pgbouncer/pgbouncer.ini
want_clients=$(sed -n 's/^max_client_conn = //p' "$ini")
want_pools=$(sed -n 's/^\([a-z_]*\) = host=postgres .* pool_size=\([0-9]*\) .*/\1=\2/p' "$ini" | sort | tr '\n' ' ')
console() {
	k exec -i -n data deploy/pgbouncer -- sh -c \
		"PGPASSWORD=\"\$PGBOUNCER_STATS_PASSWORD\" psql --host 127.0.0.1 --port 6432 --username pgbouncer_stats --dbname pgbouncer \
			--no-align --tuples-only --command '$1'"
}
# Columns by |: an empty one, force_user of an alias, must keep its place.
got_clients=$(console 'SHOW CONFIG' | awk -F '|' '$1 == "max_client_conn" { print $2 }')
got_pools=$(console 'SHOW DATABASES' | awk -F '|' '$1 != "pgbouncer" { print $1 "=" $6 }' | sort | tr '\n' ' ')
if [ -n "$want_pools" ] && [ "$got_clients" = "$want_clients" ] && [ "$got_pools" = "$want_pools" ]; then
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
bootstrap="kafka-kafka-bootstrap:9092"
password() { k get secret "kafka-user-$1" -n data -o jsonpath='{.data.password}' | base64 -d; }
signin() {
	{
		echo 'security.protocol=SASL_PLAINTEXT'
		echo 'sasl.mechanism=SCRAM-SHA-512'
		printf 'sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="%s" password="%s";\n' \
			"$1" "$(password "$1")"
	} | k exec -i -n data "$broker" -c kafka -- sh -c "cat > /tmp/check-$1.properties"
}
kafka() {
	user=$1 tool=$2
	shift 2
	k exec -i -n data "$broker" -c kafka -- "/opt/kafka/bin/$tool" --bootstrap-server "$bootstrap" --command-config "/tmp/check-$user.properties" "$@"
}
signin stand
signin wallet

# The topics are those of the table, each with its partitions and its
# cleanup policy; the broker leaves out a policy that is its default,
# delete.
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

# The users are those of the table, each ready, with the quotas of the
# table.
name="the Kafka users and quotas of the table"
quota() { sed -n "/^  quotas:/,/^\$/s/^    $1: \\([0-9]*\\)\$/\\1/p" "$table"; }
want_quotas="$(quota producer_byte_rate) $(quota consumer_byte_rate) $(quota request_percentage) True"
want_users=$(sed -n '/^  users:/,/^  quotas:/s/^    \([a-z-]*\):$/\1/p' "$table" | sort | tr '\n' ' ')
user_line='{.metadata.name} {.spec.quotas.producerByteRate} {.spec.quotas.consumerByteRate} {.spec.quotas.requestPercentage}'
user_line="$user_line {.status.conditions[?(@.type==\"Ready\")].status}"
if users=$(k get kafkausers -n data -o jsonpath="{range .items[*]}$user_line{\"\\n\"}{end}") && [ -n "$users" ]; then
	got_users=$(echo "$users" | awk 'NF { print $1 }' | sort | tr '\n' ' ')
	unlike=$(echo "$users" | awk -v want="$want_quotas" 'NF && $2 " " $3 " " $4 " " $5 != want { print $1 }')
	if [ "$got_users" = "$want_users" ] && [ -z "$unlike" ]; then
		ok "$name"
	else
		fail "$name" "users $got_users, want $want_users; not ready or other quotas than $want_quotas: $(echo $unlike)"
	fi
else
	fail "$name" "the Kafka users could not be read"
fi

# A service reaches only its own topics.
refused=$(echo probe | kafka wallet kafka-console-producer.sh --topic feed.odds --command-property request.timeout.ms=10000 2>&1 |
	grep -c -i 'not authorized to access topics\|TOPIC_AUTHORIZATION_FAILED')
if [ "$refused" -gt 0 ]; then ok "wallet-service refused on feed.odds"; else fail "wallet-service refused on feed.odds" "the write was not refused"; fi

# Every group of the services in the table is stable with members: the
# consumers by their names, the readers of a copy by the prefixes of their
# names. Two prefixes name no group that stays: line-service reads its
# topic back at a start and leaves, and the stand reads only for a run.
name="every group stable with members"
states=$(kafka stand kafka-consumer-groups.sh --describe --all-groups --state 2>/dev/null | awk 'NF >= 5 && $1 != "GROUP" { print $1, $(NF - 1), $NF }')
names() { sed -n "/^  users:/,/^  quotas:/s/^      $1: \[\(.*\)\]$/\1/p" "$table" | tr ',' ' '; }
groups=$(names groups)
prefixes=$(names group_prefixes)
unstable=""
for group in $groups; do
	echo "$states" | awk -v g="$group" '$1 == g && $2 == "Stable" && $3 > 0 { found = 1 } END { exit !found }' || unstable="$unstable $group"
done
for prefix in $prefixes; do
	case $prefix in line-restore- | stand-) continue ;; esac
	echo "$states" | awk -v p="$prefix" 'index($1, p) == 1 && $2 == "Stable" && $3 > 0 { found = 1 } END { exit !found }' || unstable="$unstable $prefix*"
done
if [ -z "$(echo $groups)" ]; then
	fail "$name" "the table names no group"
elif [ -n "$unstable" ]; then
	fail "$name" "not stable:$unstable"
else
	ok "$name"
fi

# --- through web-proxy -------------------------------------------------------

for host in brand-a.localhost brand-b.localhost bo.localhost; do
	code=$(curl --silent --max-time 10 --output /dev/null --write-out '%{http_code}' --header "Host: $host:$proxy_port" "http://127.0.0.1:$proxy_port/")
	if [ "$code" = 200 ]; then ok "a page of $host"; else fail "a page of $host" "HTTP $code"; fi
done

# A new player of Brand A signs up, signs in and reads the balance through
# the API; the tokens come in the body and go back as a bearer. A new one
# each run: its sign-up writes the events whose way out of the outboxes
# the next check watches.
#
# On a slow machine the first calls of BFF to the realm and to
# player-service, just after the start, can run over their deadlines, and
# BFF answers 503 and asks for a repeat. The steps are repeated, the
# sign-up with the same Idempotency-Key as BFF asks, for two minutes at
# most; a failure names the last answer of each step, with the code of
# BFF's refusal.
name="a player through the API"
brand=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa
email="check-$(date +%s)@example.com"
secret="check-$(date +%s)-password"
key=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
site="http://brand-a.localhost:$proxy_port"
api() { curl --silent --max-time 10 --header "Origin: $site" --header 'Content-Type: application/json' \
	--resolve "brand-a.localhost:$proxy_port:127.0.0.1" --write-out ' %{http_code}' "$@"; }
# An answer of api is its body, a space and its status, 000 when none came
# within 10 s; said names the status and the code of a refusal, never the
# body, which holds the tokens.
said() {
	if [ "${1##* }" = 000 ]; then echo "no answer within 10 s"; return; fi
	echo "HTTP ${1##* }$(echo "$1" | sed -n 's/.*"code":"\([A-Z_]*\)".*/ \1/p')"
}
deadline=$(($(date +%s) + 120))
while :; do
	signin="" balance=""
	signup=$(api --header "Idempotency-Key: $key" \
		--data "{\"brand_id\":\"$brand\",\"full_name\":\"Check Of The Stand\",\"email\":\"$email\",\"currency\":\"EUR\",\"password\":\"$secret\"}" \
		"$site/api/signup")
	if [ "${signup##* }" = 201 ]; then
		signin=$(api --data "{\"brand_id\":\"$brand\",\"email\":\"$email\",\"password\":\"$secret\"}" "$site/api/signin")
		token=$(echo "$signin" | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
		if [ -n "$token" ]; then
			balance=$(api --header "Authorization: Bearer $token" "$site/api/balance")
			[ "${balance##* }" = 200 ] && break
		fi
	fi
	[ "$(date +%s)" -ge "$deadline" ] && break
	sleep 5
done
if [ "${balance##* }" = 200 ]; then
	ok "$name"
else
	fail "$name" "after 120 s, sign-up $(said "$signup")${signin:+, sign-in $(said "$signin")}${balance:+, balance $(said "$balance")}"
fi

# What the smoke wrote leaves the outboxes within half a minute. The answer
# is the total of the unpublished events, then the count of each outbox.
name="the outboxes empty after the smoke"
pending=""
for attempt in $(seq 30); do
	if pending=$(sql "SELECT format('%s wallet=%s settlement=%s player=%s', w + s + p, w, s, p) FROM (SELECT
		(SELECT count(*) FROM wallet.outbox_events WHERE published_at IS NULL) AS w,
		(SELECT count(*) FROM settlement.outbox_events WHERE published_at IS NULL) AS s,
		(SELECT count(*) FROM player.outbox_events WHERE published_at IS NULL) AS p) AS outboxes") && [ "${pending%% *}" = 0 ]; then
		break
	fi
	sleep 1
done
if [ "${pending%% *}" = 0 ]; then
	ok "$name"
elif [ -n "$pending" ]; then
	fail "$name" "unpublished after 30 s: ${pending#* }"
else
	fail "$name" "the outboxes could not be read"
fi

# --- alerts and dashboards ---------------------------------------------------

# Grafana serves every dashboard of infra/dashboards by its UID, in the
# folder of the stand. Its sidecar loads them a few seconds after the third
# layer makes their ConfigMaps. The account comes from its Secret, and goes
# to curl on its standard input, not on the command line.
grafana_user=$(k get secret grafana-admin -n observability -o jsonpath='{.data.admin-user}' | base64 -d)
grafana_password=$(k get secret grafana-admin -n observability -o jsonpath='{.data.admin-password}' | base64 -d)
grafana() {
	printf 'user = "%s:%s"\n' "$grafana_user" "$grafana_password" |
		curl --silent --max-time 10 --config - "http://127.0.0.1:$grafana_port$1"
}
uids=$(sed -n 's/^  "uid": "\(.*\)",$/\1/p' infra/dashboards/*.json)
for attempt in $(seq 30); do
	missing=""
	for uid in $uids; do
		grafana "/api/dashboards/uid/$uid" | grep -q '"folderUid":"pocketbook"' || missing="$missing $uid"
	done
	[ -z "$missing" ] && break
	sleep 2
done
if [ -z "$(echo $uids)" ]; then
	fail "the five dashboards in Grafana" "infra/dashboards names no UID"
elif [ -n "$missing" ]; then
	fail "the five dashboards in Grafana" "not served in the folder Pocketbook:$missing"
else
	ok "the five dashboards in Grafana"
fi

# Prometheus evaluates every rule of infra/alerts/rules.yaml, each with the
# health ok. The operator hands a new rule to Prometheus through a mounted
# file, which the kubelet refreshes within a minute or two: a rule not yet
# loaded or not yet evaluated is waited for.
prometheus() { curl --silent --max-time 10 "http://127.0.0.1:$prometheus_port$1"; }
want_rules=$(grep -c '^      - alert: ' infra/alerts/rules.yaml)
rules_ok=0
rules_all=0
for attempt in $(seq 60); do
	health=$(prometheus '/api/v1/rules?type=alert' | grep -o '"health":"[a-z]*"')
	rules_all=$(echo "$health" | grep -c .)
	rules_ok=$(echo "$health" | grep -c '"ok"')
	[ "$rules_all" -eq "$want_rules" ] && [ "$rules_ok" -eq "$want_rules" ] && break
	sleep 3
done
if [ "$want_rules" -gt 0 ] && [ "$rules_all" -eq "$want_rules" ] && [ "$rules_ok" -eq "$want_rules" ]; then
	ok "every rule of the alerts loaded with the health ok"
else
	fail "every rule of the alerts loaded with the health ok" "$rules_ok ok of $rules_all loaded, want $want_rules"
fi

if prometheus '/api/v1/alertmanagers' | grep -q '"activeAlertmanagers":\[{'; then
	ok "Prometheus sends its alerts to Alertmanager"
else
	fail "Prometheus sends its alerts to Alertmanager" "Prometheus knows no active Alertmanager"
fi

# A test alert, marked with this run, is taken and routed. It has no
# severity, so it goes to the receiver null and never to Telegram; it ends
# by itself when Alertmanager hears nothing more of it.
run="check-$(date +%s)"
alert="[{\"labels\":{\"alertname\":\"StandCheck\",\"run\":\"$run\"},\"annotations\":{\"summary\":\"The test alert of infra/check.sh.\"}}]"
posted=$(curl --silent --max-time 10 --output /dev/null --write-out '%{http_code}' --header 'Content-Type: application/json' \
	--data "$alert" "http://127.0.0.1:$alertmanager_port/api/v2/alerts")
received=""
for attempt in $(seq 10); do
	received=$(curl --silent --max-time 10 "http://127.0.0.1:$alertmanager_port/api/v2/alerts?filter=run%3D%22$run%22")
	echo "$received" | grep -q "\"$run\"" && break
	sleep 1
done
if [ "$posted" = 200 ] && echo "$received" | grep -q "\"$run\"" && echo "$received" | grep -q '"receivers":\[{"name":"null"}\]'; then
	ok "a test alert reaches Alertmanager"
else
	fail "a test alert reaches Alertmanager" "POST HTTP $posted; listed: ${received:-nothing}"
fi

if [ "$failed" -ne 0 ]; then
	echo "check: the stand has failed checks"
	exit 1
fi
echo "check: the stand passes every check"
