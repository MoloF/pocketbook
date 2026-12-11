#!/bin/sh
# Starts the Redis of the stand. Redis gives a user its rights in the file
# named by `aclfile` and takes nothing from its environment, while the
# passwords live in .env. So the script renders users.acl of the repository,
# which carries the name of a variable in place of every password, into that
# file, and then becomes the entrypoint of the image, which drops root and
# starts the server as it always does.
#
# The containers of the tests start Redis with this same script.
set -eu

template=/opt/pocketbook/users.acl
acl_file=/run/redis/users.acl
config=/etc/redis/redis.conf

# names collects the variables that were read, so that the server does not
# inherit them.
names=""

# Renders one line of the template: >@NAME@ becomes the password in the
# variable NAME. A password of Redis is written after a `>`, which is where
# the placeholder stands; the @ of a category such as -@all is left alone.
# A password never reaches a command line, where ps would show it: printf
# and the expansions are the shell's own, and the only program this script
# runs is the server.
render_line() {
	case $1 in
	*">@"*)
		rest=${1#*">@"}
		name=${rest%%"@"*}
		case ${rest#*"@"} in
		*">@"*)
			echo "redis: the line has more than one password: $1" >&2
			exit 1
			;;
		esac
		# eval reads the assignment first and expands the variable after, so
		# a password with a dollar or a quote in it is not read as part of
		# it. A variable that is not set stops the script with its name.
		eval "value=\${$name:?}"
		printf '%s>%s%s\n' "${1%%">@"*}" "$value" "${rest#*"@"}"
		names="$names $name"
		;;
	*)
		printf '%s\n' "$1"
		;;
	esac
}

# The rendered file does not go next to the configuration: the entrypoint of
# the image expects the configuration file to be alone in its directory and
# writes a notice for every other file it finds there.
mkdir -p "$(dirname "$acl_file")"

umask 077
# Only the `user` lines are rendered. Redis reads the file as a list of
# them, and the comments that explain the users belong to the template in
# the repository, which has no password in it.
{
	while IFS= read -r line; do
		case $line in
		"" | "#"*) continue ;;
		esac
		render_line "$line"
	done
} <"$template" >"$acl_file"

# The server reads the file once the entrypoint has dropped root, so the
# file belongs to the user it drops to.
chown redis "$acl_file"

# Redis has the file now and no use for the passwords themselves. The names
# are split into words on purpose: unset takes one per argument.
if [ -n "$names" ]; then
	unset $names
fi
exec /usr/local/bin/docker-entrypoint.sh redis-server "$config"
