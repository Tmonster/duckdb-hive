#!/usr/bin/env bash
# Hive's side of test/sql/interop/verify_write: after the sqllogictests wrote their tables with DuckDB, runs every
# test/sql/interop/verify_write/<test>.hql with Hive's engine (beeline in the HiveServer2 container) and compares its
# output, tab separated, to <test>.hql.out. HIVE_INTEROP_UPDATE=1 writes the outputs instead of comparing them.
set -uo pipefail
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
test_dir="$script_dir/../../test/sql/interop/verify_write"
failed=0
for query in "$test_dir"/*.hql; do
	name="$(basename "$query")"
	expected="$query.out"
	actual="$(mktemp)"
	if ! "$script_dir/beeline.sh" -f "/interop/verify_write/$name" > "$actual" 2> "$actual.err"; then
		echo "FAILED: $name: beeline failed"
		grep -iE "error|exception" "$actual.err" | head -20
		failed=1
		continue
	fi
	if [[ "${HIVE_INTEROP_UPDATE:-0}" == "1" ]]; then
		cp "$actual" "$expected"
		echo "updated: $name.out"
	elif diff -u "$expected" "$actual"; then
		echo "passed: $name"
	else
		echo "FAILED: $name: Hive's result differs from $name.out"
		failed=1
	fi
	rm -f "$actual" "$actual.err"
done
exit $failed
