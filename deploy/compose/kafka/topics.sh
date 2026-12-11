#!/bin/sh
# Declares the topics of the stand and checks that they are as declared.
#
# The broker creates no topic by itself (KAFKA_AUTO_CREATE_TOPICS_ENABLE in
# compose.yaml): a topic exists because it is in the list below, with the
# number of partitions and the cleanup policy the list gives it. `make up`
# runs this file inside the container of the broker, once the broker is
# ready, with the address of the broker as its argument.
#
# The list is the table of topics in the spec (MEC-KAFKA): the seven topics
# of the services, and the dead-letter topics of the consumers that run. A
# dead-letter topic comes with the first consumer that needs it: wallet-service
# reads player.events and line.odds, and a message neither of its readers can
# ever process goes to <topic>.dlq. Such a topic is not compacted whatever its
# source is: every message in it is a separate alert, and a later one of the
# same key must not take an earlier one away. A program that wants a topic
# for a test or a load run creates it itself.
#
# Run again, the script creates only what is missing and checks everything.
# A topic that exists with other partitions or another policy fails the
# check: the stand keeps no data, so `make down` and `make up` put it right.
set -eu

bootstrap="${1:?usage: topics.sh <host:port of the broker>}"
kafka_topics=/opt/kafka/bin/kafka-topics.sh

# Twelve partitions a topic: the number of the spec for the money topics and
# line.odds, taken for all of them so that the stand has one number.
partitions=12

# name:cleanup policy. A compacted topic keeps the last message of every
# key: the line and the state of a player are read from the start by every
# new consumer, and only the latest value of a key matters to it.
topics="
feed.odds:delete
feed.results:delete
line.odds:compact
player.events:compact
bet.events:delete
wallet.events:delete
settlement.events:delete
player.events.dlq:delete
line.odds.dlq:delete
"

existing=$("$kafka_topics" --bootstrap-server "$bootstrap" --list)

for topic in $topics; do
	name=${topic%%:*}
	policy=${topic##*:}
	if printf '%s\n' "$existing" | grep -qxF "$name"; then
		continue
	fi
	# One replica: the stand is one broker.
	"$kafka_topics" --bootstrap-server "$bootstrap" --create \
		--topic "$name" \
		--partitions "$partitions" \
		--replication-factor 1 \
		--config "cleanup.policy=$policy" >/dev/null
	echo "topics: created $name"
done

# A topic exists a moment before its partitions have leaders, and a client
# that asks in that moment is refused. So the check is repeated until every
# partition of every topic has a leader; what a topic is declared with is
# checked in the same answer and does not change with time.
attempts=30
attempt=1
while :; do
	description=$("$kafka_topics" --bootstrap-server "$bootstrap" --describe)

	waiting=""
	for topic in $topics; do
		name=${topic%%:*}
		policy=${topic##*:}

		# The answer is lines of fields with a tab between them. A name and
		# a policy are compared whole and as they are written, never as a
		# pattern: the dot of feed.odds would match any character, and
		# "compact" is also the start of the policy "compact,delete".
		summary=$(printf '%s\n' "$description" | awk -F '\t' -v topic="Topic: $name" '$1 == topic')
		if [ -z "$summary" ]; then
			echo "topics: the broker does not list $name"
			exit 1
		fi
		case "$summary" in
			*"	PartitionCount: $partitions	"*) ;;
			*)
				echo "topics: $name is not declared with $partitions partitions:"
				echo "$summary"
				exit 1
				;;
		esac
		# The field Configs is a list with commas, and a policy of two
		# values is written with a comma of its own: what follows the policy
		# and has no "=" in it still belongs to the policy.
		declared=$(printf '%s\n' "$summary" | awk -F '\t' '{
			for (i = 1; i <= NF; i++) {
				if (index($i, "Configs: ") != 1) continue
				count = split(substr($i, 10), configs, ",")
				for (j = 1; j <= count; j++) {
					if (index(configs[j], "cleanup.policy=") != 1) continue
					declared = substr(configs[j], 16)
					while (j < count && index(configs[j + 1], "=") == 0) declared = declared "," configs[++j]
				}
			}
			print declared
		}')
		if [ "$declared" != "$policy" ]; then
			echo "topics: $name is declared with cleanup.policy=$declared, not with cleanup.policy=$policy:"
			echo "$summary"
			exit 1
		fi

		led=$(printf '%s\n' "$description" | awk -F '\t' -v topic="Topic: $name" \
			'$1 == "" && $2 == topic && $4 ~ /^Leader: [0-9]/ { led++ } END { print led + 0 }')
		if [ "$led" -ne "$partitions" ]; then
			waiting="$waiting $name"
		fi
	done

	if [ -z "$waiting" ]; then
		break
	fi
	if [ "$attempt" -ge "$attempts" ]; then
		echo "topics: partitions without a leader after $attempts checks:$waiting"
		exit 1
	fi
	attempt=$((attempt + 1))
	sleep 1
done

echo "topics: every topic of the stand is as declared, $partitions partitions each"
