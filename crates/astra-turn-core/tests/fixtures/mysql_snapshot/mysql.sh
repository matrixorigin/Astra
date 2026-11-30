#!/bin/sh
# Offline adapter fixture. Record SQL only, never credentials or connection args.
while [ "$#" -gt 0 ]; do
  if [ "$1" = '-e' ]; then shift; sql=$1; break; fi
  shift
done
fixture_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
printf '%s\n' "$sql" >> "$fixture_dir/sql.log"
case "$sql" in
  *'SELECT current_account_name() AS name'*)
    printf '+------+\n| name |\n+------+\n| sys  |\n+------+\n'
    exit 0 ;;
  'SELECT large_utf8')
    i=0
    while [ "$i" -lt 7000 ]; do
      printf '界'
      i=$((i + 1))
    done
    exit 0 ;;
  'SELECT missing_column FROM metrics')
    printf 'ERROR 1054 (42S22) at line 1: column does not exist\n' >&2
    exit 1 ;;
  'SELECT connection_unavailable'|'UPDATE metrics SET value = 43')
    printf "ERROR 2003 (HY000): Can't connect to MySQL server\n" >&2
    exit 1 ;;
  'SELECT slow_query')
    : > "$fixture_dir/query_started"
    sleep 20
    exit 0 ;;
  'CALL record_count()'|'UPDATE metrics SET value = 42')
    printf 'ERROR 2013 (HY000) at line 1: Lost connection to MySQL server during query\n' >&2
    exit 1 ;;
  'SELECT multiple_diagnostics')
    printf '%s\n' 'ERROR 1054 (42S22) at line 1: column does not exist' \
      'ERROR 2013 (HY000) at line 2: Lost connection to MySQL server during query' >&2
    exit 1 ;;
  'CREATE SNAPSHOT '*) failure=fail_capture ;;
  'RESTORE ACCOUNT '*) failure=fail_restore ;;
  'DROP SNAPSHOT '*) failure=fail_drop ;;
  *) failure=fail_query ;;
esac
if [ -f "$fixture_dir/$failure" ]; then
  printf 'injected %s\n' "$failure" >&2
  exit 1
fi
printf 'Query OK, 1 row affected\n'
