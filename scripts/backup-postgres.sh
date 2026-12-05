#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    echo 'Usage: sh scripts/backup-postgres.sh <archive>' >&2
    exit 2
fi

archive=$1
umask 077
temporary=$(mktemp "${archive}.tmp.XXXXXX")
trap 'rm -f "$temporary"' EXIT

docker compose exec -T postgres sh -c 'exec pg_dump -Fc -U "$POSTGRES_USER" "$POSTGRES_DB"' > "$temporary"

# A hard link publishes the completed file without overwriting another backup.
ln "$temporary" "$archive"
