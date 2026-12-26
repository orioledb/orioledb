#!/bin/bash

set -eu
export PATH="$GITHUB_WORKSPACE/pgsql/bin:$GITHUB_WORKSPACE/python3-venv/bin:$PATH"

# unsets limit for coredumps size
ulimit -c unlimited -S
# sets a coredump file pattern
mkdir -p /tmp/cores-$GITHUB_SHA-$TIMESTAMP
sudo sh -c "echo \"/tmp/cores-$GITHUB_SHA-$TIMESTAMP/%t_%p.core\" > /proc/sys/kernel/core_pattern"

# remember number of oom-killer visits in syslog before test
[ -f /var/log/system.log ] && syslogfile=/var/log/system.log || syslogfile=/var/log/syslog
[ -f $syslogfile ] && cat $syslogfile | grep oom-kill | wc -l > ./ooms.tmp \
					|| { echo "Syslog file not found"; status=1; }


status=0

# Repeat the tests, not the scaffolding around them.  A dispatch asks for
# this to shake out flakes; check types that build their own throwaway
# instances just run again, while pg_tests keeps its clusters up across the
# passes, which is the more interesting thing to test anyway.
REPEATS=${REPEATS:-1}
pass_banner () { [ "$REPEATS" = 1 ] || echo "=== $1: pass $2 of $REPEATS ==="; }

cd orioledb
if [ $CHECK_TYPE = "valgrind_1" ] || [ $CHECK_TYPE = "valgrind_2" ]; then
	# make starts the goals in the order given, so name the slowest ones
	# (by valgrind job timings) first: started late, a single long file
	# would run on alone long after the rest have finished.
	if [ $CHECK_TYPE = "valgrind_1" ]; then
		targets="regresscheck_part_2 regresscheck_part_1 isolationcheck
			test/t/replication_hot_read_test.py test/t/recovery_test.py
			test/t/replication_test.py test/t/replication_2_test.py
			test/t/eviction_test.py test/t/recovery_2_test.py
			test/t/eviction_2_test.py
			test/t/rewind_xid_evict_large_test.py test/t/index_bridging_test.py
			test/t/files_test.py test/t/eviction_bgwriter_test.py
			test/t/page_fit_items_test.py test/t/types_test.py
			test/t/move_database_test.py
			testgrescheck_part_1"
	else
		targets="test/t/wal_savepoint_buffer_test.py test/t/page_pool_test.py
			test/t/checkpoint_update_test.py
			test/t/checkpoint_update_compress_test.py
			test/t/checkpoint_concurrent_test.py test/t/logical_test.py
			test/t/checkpoint_split2_test.py test/t/undo_image_chain_test.py
			test/t/checkpoint_eviction_test.py test/t/checkpoint_split1_test.py
			test/t/restartpoint_xids_test.py test/t/eviction_full_memory_test.py
			testgrescheck_part_2"
	fi
	for pass in $(seq 1 "$REPEATS"); do
		pass_banner $CHECK_TYPE "$pass"
	make USE_PGXS=1 IS_DEV=1 VALGRIND=1 $targets -j $(nproc) || status=$?
	done
elif [ $CHECK_TYPE = "sanitize" ]; then
	if [ $COMPILER = "clang" ]; then
		FAKE_STACK=1
	else
		FAKE_STACK=0 # it is really slow for gcc
	fi

	for pass in $(seq 1 "$REPEATS"); do
	pass_banner sanitize "$pass"
	UBSAN_OPTIONS="log_path=$PWD/ubsan.log" \
	ASAN_OPTIONS=$(cat <<-END
		verify_asan_link_order=0:
		detect_stack_use_after_return=$FAKE_STACK:
		detect_leaks=0:
		abort_on_error=1:
		disable_coredump=0:
		strict_string_checks=1:
		check_initialization_order=1:
		strict_init_order=1:
		detect_odr_violation=0:
		log_path=$PWD/asan.log:
		max_uar_stack_size_log=25:
	END
	) \
		make USE_PGXS=1 IS_DEV=1 installcheck -j $(nproc) || status=$?
	done
elif [ $CHECK_TYPE = "pg_tests" ]; then
    cd ../postgresql
    cat src/test/regress/parallel_schedule | sed "s/indirect_toast//" >$GITHUB_WORKSPACE/parallel_schedule_no_segfaults

    # Backport float tests patch (PostgreSQL commit da83b1ea).  Vendored in the
    # repo (ci/float-patch.patch) instead of fetched from git.postgresql.org,
    # whose gitweb endpoint intermittently returns 503 and breaks CI.
    if [ $PG_VERSION = "17" ] || [ $PG_VERSION = "16" ]; then
        git apply $GITHUB_WORKSPACE/orioledb/ci/float-patch.patch
    fi

    # Initialize data directory and set OrioleDB as default AM
    initdb -N --encoding=UTF-8 --locale=C -D $GITHUB_WORKSPACE/pgsql/pgdata

    echo "wal_level = logical" >> $GITHUB_WORKSPACE/pgsql/pgdata/postgresql.conf
    echo "shared_preload_libraries = 'orioledb'" >> $GITHUB_WORKSPACE/pgsql/pgdata/postgresql.conf
    # We don't support SSI.  Run regression/isolation tests with in 'error'
    # mode to catch the explicit errors.
    echo "orioledb.serializable = 'error'" >> $GITHUB_WORKSPACE/pgsql/pgdata/postgresql.conf

    # Start the server
    pg_ctl -D $GITHUB_WORKSPACE/pgsql/pgdata -l pg.log start

    # Run the tests
    for pass in $(seq 1 "$REPEATS"); do
    pass_banner "pg_tests upstream" "$pass"
    make -C src/test/regress installcheck -j $(nproc) || status=$?
    make -C src/test/isolation installcheck -j $(nproc) || status=$?
    make -C src/test/subscription installcheck -j $(nproc) || status=$?
    done

    if [ $status -eq 0 ]; then
        echo "default_table_access_method = 'orioledb'" >> $GITHUB_WORKSPACE/pgsql/pgdata/postgresql.conf

        git apply patches/limit.patch
        # window's frame tests depend on the scan's row order (#1576)
        git apply $GITHUB_WORKSPACE/orioledb/ci/window-order.patch
        if [ $PG_VERSION != "16" ]; then
            git apply patches/subscription_enable_oriole.diff
            git apply patches/027_stream_regress.patch
        fi
        pg_ctl -D $GITHUB_WORKSPACE/pgsql/pgdata -l pg.log restart

        # Stream through a permanent slot rather than bare streaming.  Each
        # pass below restarts the primary, and a restart makes the standby
        # resume from the START of the segment it was in.  With wal_keep_size
        # at its default 0 that segment is only safe until the next
        # RemoveOldXlogFiles -- and DROP DATABASE forces an immediate
        # checkpoint, so the reset prologue can recycle it inside the
        # standby's 5s reconnect window.  The standby then never catches up:
        # "requested WAL segment ... has already been removed", forever.  A
        # slot pins the segment until the standby has actually consumed it.
        pg_basebackup -C -S orioledb_standby -D $GITHUB_WORKSPACE/pgsql/rep_pgdata -Fp -Xs -P
        touch $GITHUB_WORKSPACE/pgsql/rep_pgdata/standby.signal
        echo "port = 5433" >> $GITHUB_WORKSPACE/pgsql/rep_pgdata/postgresql.conf
        echo "primary_conninfo = 'host=/tmp port=5432'" >> $GITHUB_WORKSPACE/pgsql/rep_pgdata/postgresql.conf
        echo "primary_slot_name = 'orioledb_standby'" >> $GITHUB_WORKSPACE/pgsql/rep_pgdata/postgresql.conf
        echo "allow_in_place_tablespaces = true" >> $GITHUB_WORKSPACE/pgsql/rep_pgdata/postgresql.conf
        pg_ctl -D $GITHUB_WORKSPACE/pgsql/rep_pgdata -l rep_pg.log start

        for pass in $(seq 1 "$REPEATS"); do
        pass_banner "pg_tests orioledb" "$pass"

        # orioledb.strict_mode is PGC_POSTMASTER, and the isolation phase below
        # turns it on.  Without putting it back, every pass would start where
        # the previous one left off: the regression runs would see strict mode
        # and REFRESH MATERIALIZED VIEW CONCURRENTLY would raise an ERROR where
        # pass 1 got a WARNING -- the filter knows the warning and not the
        # error.  Rewrite rather than append, so the file does not grow a line
        # per pass.
        sed -i '/^orioledb\.strict_mode/d' $GITHUB_WORKSPACE/pgsql/pgdata/postgresql.conf
        echo "orioledb.strict_mode = false" >> $GITHUB_WORKSPACE/pgsql/pgdata/postgresql.conf
        pg_ctl -D $GITHUB_WORKSPACE/pgsql/pgdata -l pg.log restart

        # pg_regress recreates its databases, but a tablespace is a cluster
        # object and test_setup's CREATE TABLESPACE would hit "already exists"
        # on every pass after the first.  Drop the databases that hold objects
        # in it first, or the tablespace will not go.
        psql postgres -p 5432 -c 'DROP DATABASE IF EXISTS regression' || true
        psql postgres -p 5432 -c 'DROP DATABASE IF EXISTS isolation_regression' || true
        psql postgres -p 5432 -c 'DROP TABLESPACE IF EXISTS regress_tblspace' || true

        cd src/test/regress
        make installcheck-tests EXTRA_REGRESS_OPTS="--load-extension=orioledb --schedule=$GITHUB_WORKSPACE/parallel_schedule_no_segfaults" TESTS="" -j $(nproc) || true
        cd ../../..

        # Run PostgreSQL regression tests
        make -C src/test/regress EXTRA_REGRESS_OPTS="--load-extension=orioledb" installcheck-oriole -j $(nproc) || true
        if [ -f src/test/regress/regression.diffs ]; then
          python3 ../orioledb/ci/filter_regression_diff.py --diff src/test/regress/regression.diffs > src/test/regress_filtered.diffs
          rm src/test/regress/regression.diffs
          [ -s src/test/regress_filtered.diffs ] || rm -f src/test/regress_filtered.diffs src/test/regress/regression.diffs
        fi

        sed -i '/^orioledb\.strict_mode/d' $GITHUB_WORKSPACE/pgsql/pgdata/postgresql.conf
        echo "orioledb.strict_mode = true" >> $GITHUB_WORKSPACE/pgsql/pgdata/postgresql.conf
        pg_ctl -D $GITHUB_WORKSPACE/pgsql/pgdata -l pg.log restart
        make -C src/test/isolation EXTRA_REGRESS_OPTS="--load-extension=orioledb" installcheck -j $(nproc) || true
        if [ -f src/test/isolation/output_iso/regression.diffs ]; then
          python3 ../orioledb/ci/filter_isolation_diff.py --diff src/test/isolation/output_iso/regression.diffs > src/test/isolation_filtered.diffs
          [ -s src/test/isolation_filtered.diffs ] || rm src/test/isolation_filtered.diffs src/test/isolation/output_iso/regression.diffs
        fi

        psql postgres -p 5432 -c 'CREATE EXTENSION orioledb;' || true

        # Wait for replica to synchronize with primary after tests
        replica_synced=0
        for i in $(seq 1 60); do
            primary_lsn=$(psql postgres -p 5432 -tA -c "SELECT pg_current_wal_lsn();" 2>/dev/null || echo "N/A")
            replica_lsn=$(psql postgres -p 5433 -tA -c "SELECT pg_last_wal_replay_lsn();" 2>/dev/null || echo "N/A")
            if [ "$primary_lsn" != "N/A" ] && [ "$replica_lsn" != "N/A" ] && \
               [ "$primary_lsn" = "$replica_lsn" ]; then
                echo "Replica synchronized (primary: $primary_lsn, replica: $replica_lsn)"
                replica_synced=1
                break
            fi
            echo "Waiting for replica to synchronize... ($i/60): primary=$primary_lsn replica=$replica_lsn"
            sleep 1
        done
        if [ $replica_synced -eq 0 ]; then
            echo "ERROR: Replica failed to synchronize within 30 seconds"
            exit 1
        fi

        echo "=== Replica xid_meta ==="
        psql postgres -p 5433 -x -c "SELECT * FROM orioledb_get_xid_meta();" || true
        echo "=== Replica undo_meta ==="
        psql postgres -p 5433 -x -c "SELECT * FROM orioledb_get_undo_meta();" || true
        echo "=== Replica proc retain undo locations ==="
        psql postgres -p 5433 -c "SELECT * FROM orioledb_get_proc_retain_undo_locations();" || true

        echo "=== Checking xid_meta: nextXid == runXmin + 1 ==="
        xid_check=$(psql postgres -p 5433 -tA -c "SELECT nextxid = runxmin + 1 FROM orioledb_get_xid_meta();" 2>/dev/null || echo "error")
        if [ "$xid_check" != "t" ]; then
            echo "ERROR: nextXid != runXmin + 1"
            psql postgres -p 5433 -x -c "SELECT * FROM orioledb_get_xid_meta();" || true
            status=1
        fi

        echo "=== Checking undo_meta: lastUsedLocation == minProcRetainLocation ==="
        undo_check=$(psql postgres -p 5433 -tA -c "SELECT bool_and(lastusedlocation = minprocretainlocation) FROM orioledb_get_undo_meta();" 2>/dev/null || echo "error")
        if [ "$undo_check" != "t" ]; then
            echo "ERROR: lastUsedLocation != minProcRetainLocation for some undo type"
            psql postgres -p 5433 -x -c "SELECT * FROM orioledb_get_undo_meta();" || true
            status=1
        fi

        echo "=== Comparing primary and replica data ==="
        for db in regression isolation_regression; do
            if ! psql -p 5432 -tA -c "SELECT 1" "$db" >/dev/null 2>&1; then
                echo "Skipping $db: database does not exist"
                continue
            fi

            echo "--- Comparing $db schema ---"
            pg_dump -s -p 5432 "$db" | grep -v '^\\\(un\)\{0,1\}restrict' > "/tmp/primary_${db}_schema.sql"
            pg_dump -s -p 5433 "$db" | grep -v '^\\\(un\)\{0,1\}restrict' > "/tmp/replica_${db}_schema.sql"
            if ! diff -u "/tmp/primary_${db}_schema.sql" "/tmp/replica_${db}_schema.sql" > "dump_diff_${db}_schema.txt"; then
                echo "ERROR: $db schema differs between primary and replica"
                head -200 "dump_diff_${db}_schema.txt"
                status=1
            else
                echo "$db schema matches"
                rm -f "dump_diff_${db}_schema.txt"
            fi

            echo "--- Comparing $db data ---"
            # Build --exclude-table flags for unlogged tables
            exclude_flags=""
            for tbl in $(psql -p 5432 -tA -c "SELECT schemaname || '.' || tablename FROM pg_tables WHERE tableowner = current_user AND tablename IN (SELECT relname FROM pg_class WHERE relpersistence = 'u')" "$db" 2>/dev/null); do
                exclude_flags="$exclude_flags --exclude-table=$tbl"
            done
            # pg_dump -Fd refuses a non-empty directory, and sort_dump.py
            # would otherwise diff this pass's dump against files left by the
            # previous one.  Both matter once REPEATS > 1.
            rm -rf "/tmp/primary_${db}_data" "/tmp/replica_${db}_data" \
                   "/tmp/primary_${db}_sorted" "/tmp/replica_${db}_sorted"

            pg_dump -a -Fd --compress=0 -p 5432 $exclude_flags -f "/tmp/primary_${db}_data" "$db"
            pg_dump -a -Fd --compress=0 -p 5433 $exclude_flags -f "/tmp/replica_${db}_data" "$db"
            python3 ../orioledb/ci/sort_dump.py "/tmp/primary_${db}_data" "/tmp/primary_${db}_sorted"
            python3 ../orioledb/ci/sort_dump.py "/tmp/replica_${db}_data" "/tmp/replica_${db}_sorted"
            if ! diff -ru "/tmp/primary_${db}_sorted" "/tmp/replica_${db}_sorted" > "dump_diff_${db}_data.txt"; then
                echo "ERROR: $db data differs between primary and replica"
                head -200 "dump_diff_${db}_data.txt"
                status=1
            else
                echo "$db data matches"
                rm -f "dump_diff_${db}_data.txt"
            fi
        done

        done

        pg_ctl -D $GITHUB_WORKSPACE/pgsql/rep_pgdata -l rep_pg.log stop
        # The standby is gone, so nothing will consume the slot; leaving it
        # behind would pin WAL for the whole subscription/recovery run below.
        psql postgres -p 5432 -c "SELECT pg_drop_replication_slot('orioledb_standby')" || true
        if [ $PG_VERSION != "16" ]; then
            make -C src/test/subscription installcheck-oriole -j $(nproc) || status=$?
            make -C src/test/recovery installcheck-oriole -j $(nproc) || status=$?
            if [ -f src/test/recovery/tmp_check/regression.diffs ]; then
              python3 ../orioledb/ci/filter_regression_diff.py --diff src/test/recovery/tmp_check/regression.diffs > src/test/recovery_filtered.diffs
              rm src/test/recovery/tmp_check/regression.diffs
              [ -s src/test/recovery_filtered.diffs ] || rm -f src/test/recovery_filtered.diffs
            fi
        fi
    fi
    pg_ctl -D $GITHUB_WORKSPACE/pgsql/pgdata -l pg.log stop
elif [ $CHECK_TYPE = "ext_tests" ]; then
	# Extension compatibility: run the regression suites that contrib modules
	# and pinned third-party extensions ship, unmodified, against a server
	# whose default table access method is orioledb.  Informational: the
	# product is the report (ci/ext/work/results/report.md, also appended to
	# the step summary); a failing suite does not fail the job.
	ext_pgdata=$GITHUB_WORKSPACE/pgsql/ext_pgdata
	# Toolchains the external builds need beyond ci/prerequisites.sh: PostGIS
	# (autotools + GEOS/PROJ/GDAL/SFCGAL/protobuf-c), pgsodium/vault
	# (libsodium), pgaudit (gssapi), and cargo-pgrx for the Rust extensions
	# (run.py installs the exact cargo-pgrx version each crate pins).
	sudo apt-get -y install -qq autoconf automake libtool gettext xsltproc docbook-xsl \
		libgeos-dev libproj-dev libgdal-dev libxml2-dev libjson-c-dev libprotobuf-c-dev protobuf-c-compiler \
		libsfcgal-dev libpcre2-dev libsodium-dev libkrb5-dev
	# Ubuntu's cargo predates edition 2024, which cargo-pgrx 0.16 needs.
	curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable
	export PATH=$HOME/.cargo/bin:$PATH
	# Ubuntu's libsodium predates the ipcrypt API current pgsodium uses.
	(curl -fsSL https://download.libsodium.org/libsodium/releases/LATEST.tar.gz | tar -xz -C /tmp \
		&& cd /tmp/libsodium-stable && ./configure --prefix=/usr >/dev/null && make -j$(nproc) >/dev/null && sudo make install >/dev/null)
	initdb -N --encoding=UTF-8 --locale=C -D $ext_pgdata
	cp $ext_pgdata/postgresql.conf $ext_pgdata/postgresql.conf.initdb
	ci/ext/fetch.sh --pg-major $PG_VERSION
	# Third-party extensions are built and installed first (dependencies
	# first): a suite's server may have to preload them.
	python3 ci/ext/run.py --build-only || echo "ext_tests: some external builds failed"
	# Suites that need the same start-time settings (shared_preload_libraries,
	# wal_level, ...: whatever their own temp-config asks for) share a server;
	# each distinct set gets a fresh start, the way `make check` gives those
	# modules their own temp instance.  Everything else run.py applies per
	# suite with ALTER SYSTEM and resets afterwards.
	for gid in $(python3 ci/ext/run.py --list-groups \
			| python3 -c 'import json,sys; print(" ".join(str(g["id"]) for g in json.load(sys.stdin)))'); do
		cp $ext_pgdata/postgresql.conf.initdb $ext_pgdata/postgresql.conf
		rm -f $ext_pgdata/postgresql.auto.conf
		python3 ci/ext/run.py --config-only --group $gid | grep -v '^#' \
			| sed "s/^\([^=]*\)=\(.*\)$/\1 = '\2'/" >> $ext_pgdata/postgresql.conf
		pg_ctl -D $ext_pgdata -l ext_pg.log start
		python3 ci/ext/run.py --group $gid || echo "ext_tests: group $gid exited with $?"
		pg_ctl -D $ext_pgdata -l ext_pg.log stop
		mv ext_pg.log ci/ext/work/results/server-group$gid.log
	done
	python3 ci/ext/report.py --step-summary || status=$?
elif [ $CHECK_TYPE = "dm_log_writes" ]; then
	# Run only the recovery tests with OS buffer loss simulation enabled.
	# Each crash point uses dm-log-writes: only writes that reached the
	# block device before the mark survive, discarding OS-buffered data.
	for pass in $(seq 1 "$REPEATS"); do
		pass_banner dm_log_writes "$pass"
	make USE_PGXS=1 IS_DEV=1 USE_DM_LOG_WRITES=1 test/t/recovery_test.py test/t/recovery_2_test.py || status=$?
	done
else
	for pass in $(seq 1 "$REPEATS"); do
		pass_banner "$CHECK_TYPE" "$pass"
	make USE_PGXS=1 IS_DEV=1 installcheck -j $(nproc) || status=$?
	done
fi
cd ..

exit $status
