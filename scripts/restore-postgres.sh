#!/bin/sh
set -eu

if [ "$#" -ne 2 ] || [ ! -r "$1" ]; then
    echo 'Usage: sh scripts/restore-postgres.sh <archive> <new_database>' >&2
    exit 2
fi

case "$2" in
    ''|*[!a-zA-Z0-9_]*) echo 'Use letters, digits and underscores for the new database name.' >&2; exit 2 ;;
esac

docker compose exec -T postgres sh -c 'exec createdb -U "$POSTGRES_USER" "$1"' sh "$2"
docker compose exec -T postgres sh -c 'exec pg_restore --exit-on-error --single-transaction --no-owner -U "$POSTGRES_USER" -d "$1"' sh "$2" < "$1"
