#!/usr/bin/env bash
# Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
#
# diff_data end to end: the built `diff_data` as a user runs it, on two databases of a real
# PostgreSQL seeded with known differences - the SQL it writes applied with psql, as written. GitHub
# Actions runs it (.github/workflows/e2e.yml) with the binary built for line coverage; by hand:
# `cargo build`, then DIFF_DATA_PG="host=127.0.0.1 port=5432 user=postgres" e2e/run.sh (a server
# where that user may create and drop databases dd_e2e_*, and psql).
#
# ## What is asserted
#
# F1 a whole diff, a file per table and kind with a master script: applied to the target, every
#    table of the target is the reference's, row for row - inserted, updated (NULLs, quotes,
#    unicode, arrays, jsonb, numerics, bytea, dates), deleted - parents and children in their
#    foreign keys' order, a composite key and a table without a sequence among them
# F2 a second run finds nothing: its SQL changes no row
# F3 one file (--single-file), from the same differences: the same result
# F4 a schema of its own (--reference-schema / --target-schema): only that schema's tables
# F5 --ignore-column: a column that differs only there is left; --where: rows outside it are left
# F6 a target without a reference column: the table left out, said (DA-E006), the run goes on; a bad connection string
#    exits 1
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
BIN="${DIFF_DATA_BIN:-$ROOT/target/debug/diff_data}"
PG="${DIFF_DATA_PG:?DIFF_DATA_PG: a server where its user creates and drops databases, as for tests/diff_live.rs}"
WORK="${E2E_WORK:-$(mktemp -d /tmp/dd-e2e.XXXXXX)}"
REF="$PG dbname=dd_e2e_ref"
TGT="$PG dbname=dd_e2e_tgt"
export DIFF_DATA_LOCALE=en
mkdir -p "$WORK"

PASS=0; FAIL=0
ok() { PASS=$((PASS + 1)); echo "  ok   $*"; }
bad() { FAIL=$((FAIL + 1)); echo "  FAIL $*"; }
check() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: expected [$2], got [$3]"; fi; }
summary() { echo "== e2e: $PASS passed, $FAIL failed"; [ "$FAIL" = 0 ]; exit $?; }
finish() {
	[ "${E2E_KEEP:-}" = 1 ] && return
	psql "$PG dbname=postgres" -qAt -c "drop database if exists dd_e2e_ref" -c "drop database if exists dd_e2e_tgt" >/dev/null 2>&1
}
trap finish EXIT
q() { psql "$1" -qAt -v ON_ERROR_STOP=1 -c "$2" 2>&1; }

# the tables, the same in both; then the rows, the target's differing from the reference's
SCHEMA="
create table customers (id serial primary key, name text not null, email text, updated_at timestamptz);
create table orders (id bigint primary key, customer_id int not null references customers(id), amount numeric(12,2),
	note text, tags text[], meta jsonb, placed date);
create table items (order_id bigint not null references orders(id), line int not null, qty int not null, price numeric(10,3),
	primary key (order_id, line));
create table blobs (k text primary key, v bytea, flag boolean, ratio double precision);
create schema s2;
create table s2.kv (k text primary key, v text, n int);
create table s2.only_ref (id int primary key, v text);
"
BASE="
insert into customers (id, name, email, updated_at) values
	(1, 'Ann', 'ann@example.com', '2026-01-01 10:00+00'), (2, 'Bob', null, '2026-01-02 11:00+00'),
	(3, 'O''Hara', 'oh@example.com', '2026-01-03 12:00+00'), (4, 'Zoë ✓', 'z@example.com', null);
select setval('customers_id_seq', 10);
insert into orders values
	(10, 1, 12.50, 'first', '{a,b}', '{\"k\": 1}', '2026-02-01'), (11, 1, 0.01, null, '{}', null, '2026-02-02'),
	(12, 2, 999999.99, 'tab	and \\\\ backslash', '{\"with space\",\"it''s\"}', '{\"a\": [1, 2, {\"b\": null}]}', '2026-02-03'),
	(13, 3, -5, 'neg', null, '[]', null);
insert into items values (10, 1, 2, 1.5), (10, 2, 1, 0.333), (11, 1, 10, 0), (12, 1, 1, 100), (13, 1, 3, null);
insert into blobs values ('a', '\\x00ff10', true, 1.5), ('b', null, false, -0.25), ('c', '\\x', null, 1e300);
insert into s2.kv values ('x', 'one', 1), ('y', 'two', 2), ('z', null, null);
insert into s2.only_ref values (1, 'r');
"
# what the target has instead: rows missing, changed, extra - each kind in each table
DRIFT="
delete from items where (order_id, line) in ((10, 2), (13, 1));
update items set qty = 99 where order_id = 11;
delete from orders where id = 13;
update orders set note = 'changed', tags = '{z}', meta = '{\"k\": 2}' where id = 10;
update orders set amount = null, note = 'x' where id = 11;
insert into customers (id, name) values (7, 'Extra');
insert into orders values (70, 7, 1, 'extra order', null, null, null);
insert into items values (70, 1, 1, 1);
update customers set email = 'other@example.com', updated_at = null where id = 2;
update customers set name = 'O''Hara Jr' where id = 3;
delete from blobs where k = 'c';
update blobs set v = '\\x01', ratio = 2 where k = 'a';
insert into blobs values ('d', '\\xdead', true, 0);
update s2.kv set v = 'TWO' where k = 'y';
delete from s2.kv where k = 'z';
insert into s2.kv values ('w', 'extra', 0);
"
TABLES="customers:id orders:id items:order_id,line blobs:k s2.kv:k s2.only_ref:id"
dump() { # dump <conninfo> <table> <key>: the table's rows in key order, as COPY writes them
	psql "$1" -qAt -c "copy (select * from $2 order by $3) to stdout"
}
same() { # same <what>: every table of the target is the reference's
	local t n k bad_tables=""
	for t in $TABLES; do
		n="${t%%:*}"; k="${t#*:}"
		[ "$(dump "$REF" "$n" "$k" | md5sum)" = "$(dump "$TGT" "$n" "$k" | md5sum)" ] || bad_tables+=" $n"
	done
	if [ -z "$bad_tables" ]; then ok "$1"; else bad "$1: differs in$bad_tables"; fi
}
fresh() { # the two databases again: the reference, and the target with the drift
	psql "$PG dbname=postgres" -qAt -c "drop database if exists dd_e2e_ref" -c "drop database if exists dd_e2e_tgt" \
		-c "create database dd_e2e_ref" -c "create database dd_e2e_tgt" >/dev/null || return 1
	q "$REF" "$SCHEMA $BASE" >/dev/null && q "$TGT" "$SCHEMA $BASE $DRIFT" >/dev/null
}
apply() { # apply <dir> <script>: psql runs it where it is, as its \i lines read
	(cd "$1" && psql "$TGT" -qAt -v ON_ERROR_STOP=1 -f "$2") >"$WORK/apply.log" 2>&1
}
dml() { # the INSERT, UPDATE and DELETE statements in the files of a directory
	cat "$1"/*.sql 2>/dev/null | grep -ciE '^\s*(insert|update|delete)\b'
}

echo "== diff_data e2e: $("$BIN" --version 2>&1 | head -1), work in $WORK"
fresh || { bad "the two databases could not be made"; summary; }

# ── F1 a whole diff, a file per table and kind ──────────────────────────────
for s in public s2; do
	mkdir -p "$WORK/f1-$s"
	"$BIN" -r "$REF" -t "$TGT" -o "$WORK/f1-$s/master.sql" --include-delete --no-progress \
		--reference-schema "$s" --target-schema "$s" >"$WORK/f1-$s.log" 2>&1 \
		|| bad "F1 the diff of schema $s: $(tail -2 "$WORK/f1-$s.log" | tr '\n' ' ')"
	apply "$WORK/f1-$s" master.sql || bad "F1 the SQL of schema $s did not apply: $(grep -m1 -i error "$WORK/apply.log")"
done
same "F1 applied, every table of the target is the reference's"

# ── F2 nothing left ─────────────────────────────────────────────────────────
for s in public s2; do
	mkdir -p "$WORK/f2-$s"
	"$BIN" -r "$REF" -t "$TGT" -o "$WORK/f2-$s/master.sql" --include-delete --no-progress \
		--reference-schema "$s" --target-schema "$s" >"$WORK/f2-$s.log" 2>&1 || bad "F2 the second diff of $s"
	check "F2 a second diff of schema $s writes no INSERT, UPDATE or DELETE" "0" "$(dml "$WORK/f2-$s")"
done

# ── F3 one file ─────────────────────────────────────────────────────────────
fresh || bad "F3 the databases again"
for s in public s2; do
	mkdir -p "$WORK/f3-$s"
	"$BIN" -r "$REF" -t "$TGT" -o "$WORK/f3-$s/all.sql" --single-file --include-delete --no-progress \
		--reference-schema "$s" --target-schema "$s" >"$WORK/f3-$s.log" 2>&1 || bad "F3 the diff of $s"
	check "F3 --single-file writes one file for schema $s" "1" "$(ls "$WORK/f3-$s" | wc -l)"
	apply "$WORK/f3-$s" all.sql || bad "F3 the one file of $s did not apply: $(grep -m1 -i error "$WORK/apply.log")"
done
same "F3 applied, the target is the reference's"

# ── F4 one schema only ──────────────────────────────────────────────────────
fresh || bad "F4 the databases again"
mkdir -p "$WORK/f4"
"$BIN" -r "$REF" -t "$TGT" -o "$WORK/f4/master.sql" --include-delete --no-progress \
	--reference-schema s2 --target-schema s2 >"$WORK/f4.log" 2>&1 && apply "$WORK/f4" master.sql || bad "F4 the diff of s2"
check "F4 s2.kv is the reference's" "$(dump "$REF" s2.kv k | md5sum)" "$(dump "$TGT" s2.kv k | md5sum)"
check "F4 ...and public is left as it was (the extra customer still there)" "1" "$(q "$TGT" "select count(*) from customers where id = 7")"

# ── F5 --ignore-column, --where ─────────────────────────────────────────────
fresh || bad "F5 the databases again"
mkdir -p "$WORK/f5"
"$BIN" -r "$REF" -t "$TGT" -o "$WORK/f5/master.sql" --table customers --ignore-column email --ignore-column updated_at \
	--no-progress >"$WORK/f5.log" 2>&1 && apply "$WORK/f5" master.sql || bad "F5 the diff ignoring email"
check "F5 a row that differs only in an ignored column is left (Bob's email)" "other@example.com" "$(q "$TGT" "select email from customers where id = 2")"
check "F5 ...one that differs in another is made the reference's (O'Hara)" "O'Hara" "$(q "$TGT" "select name from customers where id = 3")"
mkdir -p "$WORK/f5w"
# a table named by --table is taken as it is written (the schemas apply to a run that names
# none): s2's, schema-qualified
"$BIN" -r "$REF" -t "$TGT" -o "$WORK/f5w/master.sql" --table s2.kv --where "k <> 'y'" --include-delete \
	--no-progress >"$WORK/f5w.log" 2>&1 && apply "$WORK/f5w" master.sql || bad "F5 the diff with --where: $(tail -2 "$WORK/f5w.log" | tr '\n' ' ')"
check "F5 --where: the row outside it is left" "TWO" "$(q "$TGT" "select v from s2.kv where k = 'y'")"
check "F5 ...the rows inside it are the reference's" "1" "$(q "$TGT" "select count(*) from s2.kv where k = 'z'")"

# ── F6 a table left out, a bad connection refused ───────────────────────────
fresh || bad "F6 the databases again"
q "$TGT" "alter table blobs drop column ratio" >/dev/null
mkdir -p "$WORK/f6"
o="$("$BIN" -r "$REF" -t "$TGT" -o "$WORK/f6/master.sql" --table blobs --no-progress 2>&1)"; rc=$?
# a warning, not a stop: the table is left out of the SQL, the run goes on (DA-E006)
check "F6 a target without a reference column: the run goes on" "0" "$rc"
grep -q 'DA-E006' <<< "$o" && ok "F6 ...saying the table lacks the column (DA-E006)" || bad "F6 no DA-E006 said: $(tail -2 <<< "$o" | tr '\n' ' ')"
check "F6 ...and writing no INSERT, UPDATE or DELETE for it" "0" "$(dml "$WORK/f6")"
grep -q 'DA-E006' "$WORK/f6/master.sql" && ok "F6 ...the warning in the master script too" || bad "F6 the master script says no warning"
"$BIN" -r "port=notaport" -t "$TGT" -o "$WORK/f6/x.sql" >/dev/null 2>&1; rc=$?
check "F6 a bad connection string exits 1" "1" "$rc"
summary
