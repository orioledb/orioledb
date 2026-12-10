#!/bin/bash
# pgbench on orioledb tables with and without undofs.  Runs inside ci-repro.
#   bench.sh <seconds> <clients>
set -eu
secs=$1 clients=$2
export PATH=/pg/bin:$PATH LD_LIBRARY_PATH=/pg/lib
shim=/tmp/undofs-build

run() {
	local mode=$1 D=/tmp/undofs-bench/$1
	rm -rf "$D"; mkdir -p "$D/pgdata"
	initdb -D "$D/pgdata" --locale=C -E UTF8 >/dev/null
	cat >>"$D/pgdata/postgresql.conf" <<EOF
listen_addresses = ''
unix_socket_directories = '$D'
shared_preload_libraries = 'orioledb'
default_table_access_method = 'orioledb'
orioledb.main_buffers = 64MB
checkpoint_timeout = 30s
max_wal_size = 256MB
EOF
	if [ "$mode" = shim ]; then
		export UNDOFS_ROOT=$D/pgdata UNDOFS_JOURNAL=$D/pgdata/.undofs LD_PRELOAD=$shim/libundofs.so
	fi
	pg_ctl -D "$D/pgdata" -l "$D/pg.log" -w start >/dev/null
	unset LD_PRELOAD UNDOFS_ROOT UNDOFS_JOURNAL
	psql -h "$D" -d postgres -Xq -c "CREATE EXTENSION orioledb"
	pgbench -h "$D" -i -s 20 -q postgres >/dev/null 2>&1
	tps=$(pgbench -h "$D" -c "$clients" -j "$clients" -T "$secs" postgres 2>/dev/null |
		awk '/^tps/ {print $3; exit}')
	jsize=$(du -sh "$D/pgdata/.undofs" 2>/dev/null | cut -f1)
	echo "$mode: tps=$tps journal=${jsize:-none}"
	pg_ctl -D "$D/pgdata" -m fast stop >/dev/null
}

run plain
run shim
run plain
run shim
