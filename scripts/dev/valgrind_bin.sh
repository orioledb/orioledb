#!/bin/sh
#
# Usage: valgrind_bin.sh OUTDIR BINDIR VALGRIND_COMMAND...
#
# Fill OUTDIR with the PostgreSQL binaries of BINDIR, except that postgres is
# replaced by a script running the real one under VALGRIND_COMMAND.  With
# OUTDIR first in PATH, only the server runs under Valgrind: the test harness,
# psql, pgbench and pg_regress run natively.

set -eu

outdir=$1
bindir=$2
shift 2

rm -rf "$outdir"
mkdir -p "$outdir"
for f in "$bindir"/*; do
	ln -s "$f" "$outdir/"
done

# pg_ctl starts the postgres found next to itself after resolving symlinks,
# so it needs a real copy here to pick up the wrapper.
rm "$outdir/pg_ctl" "$outdir/postgres"
cp "$bindir/pg_ctl" "$outdir/pg_ctl"

{
	echo '#!/bin/sh'
	# pg_ctl and initdb check the version on every start
	echo "case \"\$1\" in -V|--version) exec '$bindir/postgres' \"\$@\";; esac"
	printf 'exec'
	for arg in "$@" "$bindir/postgres"; do
		printf " '%s'" "$arg"
	done
	echo ' "$@"'
} > "$outdir/postgres"
chmod +x "$outdir/postgres"
