#!/bin/sh
# Declares the topics of the stand and checks that they are as declared.
#
# The broker creates no topic by itself (KAFKA_AUTO_CREATE_TOPICS_ENABLE in
# compose.yaml): a topic exists because it is in the list below, with the
# number of partitions and the settings the list gives it. `make up` runs
# this file inside the container of the broker, once the broker is ready,
# with the address of the broker as its argument.
#
# The list is the table of topics in the spec (MEC-KAFKA): the eight topics
# of the services, and the dead-letter topics of the consumers that run. A
# dead-letter topic comes with the first consumer that needs it:
# wallet-service reads player.events and line.odds, and settlement.events
# under the group `wallet-settlement`; line-service reads feed.odds,
# feed.results and feed.events under the group `line`; settlement-service
# reads feed.results under the group `settlement-results` and bet.events
# under the group `settlement-bets`. A message no reader of them can ever process goes to
# <topic>.dlq; two groups that read one topic share its dead-letter topic,
# and the header dlq-group says whose letter it is. Such a topic is not compacted
# whatever its source is: every message in it is a separate alert, and a
# later one of the same key must not take an earlier one away. A program that
# wants a topic for a test or a load run creates it itself.
#
# Run again, the script creates only what is missing and checks everything.
# A topic that exists with other partitions or another setting fails the
# check: the stand keeps no data, so `make down` and `make up` put it right.
set -eu

bootstrap="${1:?usage: topics.sh <host:port of the broker>}"
kafka_topics=/opt/kafka/bin/kafka-topics.sh

# Twelve partitions a topic: the number of the spec for the money topics and
# line.odds, taken for all of them so that the stand has one number.
partitions=12

# name:cleanup policy[:settings of its own, separated by commas]. A compacted
# topic keeps the last message of every key: the line and the state of a
# player are read from the start by every new consumer, and only the latest
# value of a key matters to it.
#
# line.odds is compacted on a clock of its own. The cleaner takes a segment
# once a tenth of it has been written over (min.cleanable.dirty.ratio) and a
# segment is closed ten minutes after it was opened (segment.ms), so a key
# written again is cleaned in about ten minutes instead of waiting for a
# segment to fill. A tombstone, the empty message that takes a selection out
# of the line, is kept an hour longer (delete.retention.ms): more than a
# read of the topic from the start takes, so no consumer can walk past the
# selection and miss that it is gone.
#
# feed.events, the descriptions of the matches, is compacted on the same
# clock and for the same reason: line-service reads it from the start when
# it starts, and the feed takes a match that is over out of it with a
# tombstone.
topics="
feed.odds:delete
feed.results:delete
feed.events:compact:segment.ms=600000,min.cleanable.dirty.ratio=0.1,delete.retention.ms=3600000
line.odds:compact:segment.ms=600000,min.cleanable.dirty.ratio=0.1,delete.retention.ms=3600000
player.events:compact
bet.events:delete
wallet.events:delete
settlement.events:delete
player.events.dlq:delete
line.odds.dlq:delete
feed.odds.dlq:delete
feed.results.dlq:delete
feed.events.dlq:delete
bet.events.dlq:delete
settlement.events.dlq:delete
"

# The fields of an entry: its name, and every setting the topic is declared
# with, the cleanup policy first, as a list with commas.
split_topic() {
	topic_name=${1%%:*}
	rest=${1#*:}
	topic_settings="cleanup.policy=${rest%%:*}"
	case $rest in
		*:*) topic_settings="$topic_settings,${rest#*:}" ;;
	esac
}

existing=$("$kafka_topics" --bootstrap-server "$bootstrap" --list)

for topic in $topics; do
	split_topic "$topic"
	if printf '%s\n' "$existing" | grep -qxF "$topic_name"; then
		continue
	fi
	# --config takes one setting, so the list becomes a flag for each.
	flags=""
	for setting in $(printf '%s' "$topic_settings" | tr ',' ' '); do
		flags="$flags --config $setting"
	done
	# One replica: the stand is one broker.
	"$kafka_topics" --bootstrap-server "$bootstrap" --create \
		--topic "$topic_name" \
		--partitions "$partitions" \
		--replication-factor 1 \
		$flags >/dev/null
	echo "topics: created $topic_name"
done

# declared_setting prints the value the broker has for one setting of a
# topic, from the field Configs of its summary. That field is a list with
# commas, and a policy of two values is written with a comma of its own:
# what follows a value and has no "=" in it still belongs to it.
declared_setting() {
	printf '%s\n' "$1" | awk -F '\t' -v name="$2=" '{
		for (i = 1; i <= NF; i++) {
			if (index($i, "Configs: ") != 1) continue
			count = split(substr($i, 10), configs, ",")
			for (j = 1; j <= count; j++) {
				if (index(configs[j], name) != 1) continue
				declared = substr(configs[j], length(name) + 1)
				while (j < count && index(configs[j + 1], "=") == 0) declared = declared "," configs[++j]
			}
		}
		print declared
	}'
}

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
		split_topic "$topic"

		# The answer is lines of fields with a tab between them. A name and
		# a setting are compared whole and as they are written, never as a
		# pattern: the dot of feed.odds would match any character, and
		# "compact" is also the start of the policy "compact,delete".
		summary=$(printf '%s\n' "$description" | awk -F '\t' -v topic="Topic: $topic_name" '$1 == topic')
		if [ -z "$summary" ]; then
			echo "topics: the broker does not list $topic_name"
			exit 1
		fi
		case "$summary" in
			*"	PartitionCount: $partitions	"*) ;;
			*)
				echo "topics: $topic_name is not declared with $partitions partitions:"
				echo "$summary"
				exit 1
				;;
		esac
		# Every setting the topic is declared with, the cleanup policy among
		# them: a topic that exists with another value of any of them fails
		# the check, and `make up` with it.
		for setting in $(printf '%s' "$topic_settings" | tr ',' ' '); do
			declared=$(declared_setting "$summary" "${setting%%=*}")
			if [ "$declared" != "${setting#*=}" ]; then
				echo "topics: $topic_name is declared with ${setting%%=*}=$declared, not with $setting:"
				echo "$summary"
				exit 1
			fi
		done

		led=$(printf '%s\n' "$description" | awk -F '\t' -v topic="Topic: $topic_name" \
			'$1 == "" && $2 == topic && $4 ~ /^Leader: [0-9]/ { led++ } END { print led + 0 }')
		if [ "$led" -ne "$partitions" ]; then
			waiting="$waiting $topic_name"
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
