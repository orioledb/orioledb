#!/bin/bash
# Issue #1717 scenario under undofs.  Runs inside the ci-repro container.
#   repro-1717.sh <heap|orioledb> <norollback|rollback>
# norollback: SIGKILL only (control: page cache survives)
# rollback:   SIGKILL, then drop un-fsynced writes (like lazyfs::clear-cache)
set -u
am=$1 mode=$2
export PATH=/pg/bin:$PATH LD_LIBRARY_PATH=/pg/lib
shim=/tmp/undofs-build
D=/tmp/undofs-test/$am-$mode
rm -rf "$D"; mkdir -p "$D/pgdata" "$D/journal"
PGDATA=$D/pgdata

initdb -D "$PGDATA" --locale=C -E UTF8 >"$D/initdb.log" 2>&1 || { cat "$D/initdb.log"; exit 1; }
cat >>"$PGDATA/postgresql.conf" <<EOF
listen_addresses = ''
unix_socket_directories = '$D'
fsync = on
EOF
[ "$am" = orioledb ] && echo "shared_preload_libraries = 'orioledb'" >>"$PGDATA/postgresql.conf"
sync	# initdb output is the durable baseline

psqlc() { psql -h "$D" -d postgres -XAtq -v ON_ERROR_STOP=1 "$@"; }

UNDOFS_ROOT=$PGDATA UNDOFS_JOURNAL=$D/journal LD_PRELOAD=$shim/libundofs.so \
	pg_ctl -D "$PGDATA" -l "$D/pg1.log" -w start >/dev/null
[ "$am" = orioledb ] && psqlc -c "CREATE EXTENSION orioledb"
psqlc <<EOF
CREATE TABLE t (id int PRIMARY KEY, val text) USING $am;
INSERT INTO t VALUES (1, 'a');
CHECKPOINT;
EOF

pkill -9 -x postgres; while pgrep -x postgres >/dev/null; do sleep 0.1; done
sizes() { (cd "$PGDATA/orioledb_data/1" 2>/dev/null && stat -c '%n=%sB' 2 2-1.map 3 3-1.map 2>&1 | tr '\n' ' '); }
[ "$am" = orioledb ] && echo "[before rollback] $(sizes)"
if [ "$mode" != norollback ]; then
	"$shim/undofs-rollback" "$PGDATA" "$D/journal"
	[ "$am" = orioledb ] && echo "[after  rollback] $(sizes)"
fi

pg_ctl -D "$PGDATA" -l "$D/pg2.log" -w -t 60 start >/dev/null || { echo "START FAILED"; tail -20 "$D/pg2.log"; }
sel=$(psqlc -c "SELECT val FROM t WHERE id = 1" 2>&1); rc1=$?
ups=$(psqlc -c "INSERT INTO t VALUES (1, 'b') ON CONFLICT (id) DO UPDATE SET val = 'b'" 2>&1); rc2=$?
echo "[probe SELECT] rc=$rc1 out='$sel'"
echo "[probe UPSERT] rc=$rc2 out='$ups'"
grep -hE "TRAP|PANIC|evictable_tree_init_meta" "$D"/pg2.log | sed 's/^/  log: /'
pg_ctl -D "$PGDATA" -m immediate stop >/dev/null 2>&1
if [ $rc1 -eq 0 ] && [ "$sel" = a ] && [ $rc2 -eq 0 ]; then
	echo "VERDICT ($am, $mode): PASS"
else
	echo "VERDICT ($am, $mode): FAIL"
fi
