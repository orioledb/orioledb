# contrib/orioledb/Makefile
# Import make flags if make.flags file is present
-include make.flags
export

MODULE_big = orioledb
EXTENSION = orioledb
PGFILEDESC = "orioledb - orioledb transactional storage engine via TableAm"
SHLIB_LINK += -lzstd -lcurl -lssl -lcrypto

PG_REWIND_EXTENSION = pg_rewind_orioledb$(DLSUFFIX)
PG_REWIND_EXTENSION_SOURCES = src/pg_rewind_orioledb.c src/recovery/wal_reader.c

DATA_built = $(patsubst %_prod.sql,%.sql,$(wildcard sql/*_prod.sql)) orioledb_version.txt
DATA = $(filter-out $(wildcard sql/*_*.sql) $(DATA_built), $(wildcard sql/*sql))

EXTRA_CLEAN = include/utils/stopevents_defs.h \
			  include/utils/stopevents_data.h \
			  orioledb_version.txt \
			  test/valgrind_bin \
			  test/regresscheck_part_1 \
			  test/regresscheck_part_2 \
			  $(PG_REWIND_EXTENSION) \
			  $(PG_REWIND_EXTENSION).dSYM
OBJS = src/btree/btree.o \
	   src/btree/build.o \
	   src/btree/check.o \
	   src/btree/fastpath.o \
	   src/btree/find.o \
	   src/btree/insert.o \
	   src/btree/io.o \
	   src/btree/io_aio.o \
	   src/btree/iterator.o \
	   src/btree/merge.o \
	   src/btree/modify.o \
	   src/btree/page_chunks.o \
	   src/btree/page_contents.o \
	   src/btree/page_state.o \
	   src/btree/print.o \
	   src/btree/scan.o \
	   src/btree/split.o \
	   src/btree/undo.o \
	   src/catalog/cic_spool.o \
	   src/catalog/ddl.o \
	   src/catalog/free_extents.o \
	   src/catalog/indices.o \
	   src/catalog/o_aggregate_cache.o \
	   src/catalog/o_amop_cache.o \
	   src/catalog/o_amproc_cache.o \
	   src/catalog/o_class_cache.o \
	   src/catalog/o_enum_cache.o \
	   src/catalog/o_collation_cache.o \
	   src/catalog/o_database_cache.o \
	   src/catalog/o_indices.o \
	   src/catalog/o_operator_cache.o \
	   src/catalog/o_opclass_cache.o \
	   src/catalog/o_proc_cache.o \
	   src/catalog/o_range_cache.o \
	   src/catalog/o_sys_cache.o \
	   src/catalog/o_tables.o \
	   src/catalog/o_type_cache.o \
	   src/catalog/o_tablespaces.o \
	   src/catalog/sys_trees.o \
	   src/checkpoint/checkpoint.o \
	   src/checkpoint/control.o \
	   src/indexam/handler.o \
	   src/orioledb.o \
	   src/recovery/logical.o \
	   src/recovery/recovery.o \
	   src/recovery/safe_recovery.o \
	   src/recovery/pg_rewind.o \
	   src/recovery/wal.o \
	   src/recovery/wal_partial.o \
	   src/recovery/wal_reader.o \
	   src/recovery/worker.o \
	   src/rewind/rewind.o \
	   src/s3/archive.o \
	   src/s3/checkpoint.o \
	   src/s3/control.o \
	   src/s3/checksum.o \
	   src/s3/headers.o \
	   src/s3/queue.o \
	   src/s3/requests.o \
	   src/s3/worker.o \
	   src/tableam/bitmap_scan.o \
	   src/tableam/descr.o \
	   src/tableam/func.o \
	   src/tableam/handler.o \
	   src/tableam/index_scan.o \
	   src/tableam/key_range.o \
	   src/tableam/key_bitmap.o \
	   src/tableam/operations.o \
	   src/tableam/radix_selftest.o \
	   src/tableam/scan.o \
	   src/tableam/tree.o \
	   src/tableam/vacuum.o \
	   src/transam/undo.o \
	   src/transam/oxid.o \
	   src/tuple/format.o \
	   src/tuple/toast.o \
	   src/tuple/slot.o \
	   src/tuple/sort.o \
	   src/workers/bgwriter.o \
	   src/workers/interrupt.o \
	   src/utils/compress.o \
	   src/utils/o_buffers.o \
	   src/utils/page_pool.o \
	   src/utils/planner.o \
	   src/utils/seq_buf.o \
	   src/utils/stopevent.o \
	   src/utils/ucm.o \
	   $(WIN32RES)

REGRESSCHECKS = btree_sys_check \
				alter_type \
				alter_storage \
				alter_index \
				bitmap_scan \
				bitmap_fixed_types \
				btree_compression \
				btree_print \
				createas \
				database \
				ddl \
				exclude \
				explain \
				fastpath_desc \
				fastpath_types \
				native_si_scan \
				fillfactor \
				fixed_key_len \
				foreign_keys \
				generated \
				getsomeattrs \
				hypothetical \
				index_bridging \
				include_pk \
				index_only_scan_batch \
				indices \
				indices_build \
				inherits \
				ioc \
				iterator \
				joins \
				multi_insert \
				nulls \
				opclass \
				parallel_scan \
				partial \
				partition \
				pgvector \
				primary_key \
				row_level_locks \
				row_security \
				sanitizers \
				scan_key_nulls \
				seq_scan_descr_pin \
				serializable \
				stats \
				subquery \
				subtransactions \
				tableam \
				tablespace \
				temp \
				toast \
				toast_column_compress \
				trigger \
				truncate \
				types \
				database_template
# The valgrind CI jobs run these slow regression tests on an instance of their
# own (regresscheck_part_1), in parallel with the rest (regresscheck_part_2).
REGRESSCHECKS_PART_1 = indices_build parallel_scan database
REGRESSCHECKS_PART_2 = $(filter-out $(REGRESSCHECKS_PART_1),$(REGRESSCHECKS))
ISOLATIONCHECKS = bitmap_hist_scan \
				  bitmap_for_update_epq \
				  bridge_index \
				  btree_iterate \
				  btree_iterate_split \
				  btree_print_backend_id \
				  btree_scan \
				  concurrent_create_index \
				  concurrent_update_delete \
				  descr_rewrite_stale_primary \
				  descr_torn_pair \
				  fkeys \
				  forupdate_reinsert \
				  include_pk_wait \
				  included \
				  insert_fails \
				  ioc_deadlock \
				  ioc_lost_update \
				  isol_ddl \
				  isol_merge \
				  isol_rc \
				  isol_rr \
				  isol_rr_bscan \
				  isol_rr_fk \
				  isol_rr_seqscan \
				  isol_serializable \
				  load_refind_page \
				  merge \
				  parallel_idx_scan \
				  parallel_idx_scan_disk \
				  parallel_ordered_scan \
				  parallel_bitmap_scan \
				  raw_iterate_refind \
				  partition_move \
				  rightlink \
				  rll \
				  rll_deadlock \
				  rll_key_share_lost_update \
				  rll_hidden_key_update \
				  rll_mix \
				  rll_mode_raise \
				  rll_own_chain \
				  rll_lock_past_retained \
				  rll_tuple_lock_collision \
				  rll_subtrans \
				  rollback_lock_stale_copy \
				  rr_committed_locker \
				  skipundo \
				  table_lock_test \
				  concurrent_truncate \
				  seqscan_descr_inval \
				  seqscan_own_writes \
				  toast_skip_update \
				  uniq
TESTGRESCHECKS_PART_1 = test/t/amcheck_test.py \
						test/t/collate_test.py \
						test/t/commit_window_test.py \
						test/t/tablespace_test.py \
						test/t/checkpointer_test.py \
						test/t/correlation_test.py \
						test/t/eviction_bgwriter_test.py \
						test/t/eviction_compression_test.py \
						test/t/eviction_test.py \
						test/t/eviction_2_test.py \
						test/t/evict_stale_descr_test.py \
						test/t/file_operations_test.py \
						test/t/files_test.py \
						test/t/functions_test.py \
						test/t/index_bridging_test.py \
						test/t/incomplete_split_test.py \
						test/t/split_fix_race_test.py \
						test/t/split_wait_test.py \
						test/t/rightlink_change_count_test.py \
						test/t/merge_test.py \
						test/t/o_tables_test.py \
						test/t/o_tables_2_test.py \
						test/t/recovery_test.py \
						test/t/recovery_2_test.py \
						test/t/recovery_collation_test.py \
						test/t/recovery_opclass_test.py \
						test/t/recovery_stop_midrecord_test.py \
						test/t/recovery_unusual_types_test.py \
						test/t/recovery_worker_test.py \
						test/t/recovery_partial_drop_test.py \
						test/t/concurrent_index_test.py \
						test/t/concurrent_index_stopevents_test.py \
						test/t/safe_recovery_test.py \
						test/t/replication_test.py \
						test/t/replication_2_test.py \
						test/t/replication_hot_read_test.py \
						test/t/replident_full_physical_test.py \
						test/t/fuzzy_checkpoint_test.py \
						test/t/types_test.py \
						test/t/sys_cache_delete_test.py \
						test/t/undo_eviction_test.py \
						test/t/undo_ring_keep_checkpoint_test.py \
						test/t/rewind_xid_test.py \
						test/t/rewind_xid_evict_large_test.py \
						test/t/page_fit_items_test.py \
						test/t/relnode_collision_test.py \
						test/t/page_level_guard_test.py \
						test/t/proc_cache_guard_test.py \
						test/t/sys_tree_guard_test.py \
						test/t/move_database_test.py \
						test/t/database_template_test.py \
						test/t/row_lock_rr_test.py \
						test/t/unique_root_split_test.py
TESTGRESCHECKS_PART_2 = test/t/btree_prefetch_test.py \
						test/t/seq_scan_cache_test.py \
						test/t/checkpoint_concurrent_test.py \
						test/t/checkpoint_error_test.py \
						test/t/truncate_under_checkpoint_test.py \
						test/t/checkpoint_collation_test.py \
						test/t/checkpoint_eviction_test.py \
						test/t/checkpoint_moved_child_test.py \
						test/t/checkpoint_same_trx_test.py \
						test/t/checkpoint_split1_test.py \
						test/t/checkpoint_split2_test.py \
						test/t/checkpoint_split3_test.py \
						test/t/checkpoint_update_compress_test.py \
						test/t/checkpoint_update_test.py \
						test/t/ddl_test.py \
						test/t/eviction_full_memory_test.py \
						test/t/include_indices_test.py \
						test/t/partial_index_recovery_test.py \
						test/t/indices_build_test.py \
						test/t/logical_test.py \
						test/t/logical_undo_retain_test.py \
						test/t/logical_xid_leak_test.py \
						test/t/logical_xid_release_test.py \
						test/t/logical_xid_subxacts_test.py \
						test/t/merge_into_test.py \
						test/t/multi_insert_test.py \
						test/t/not_supported_yet_test.py \
						test/t/pg_dump_restore_test.py \
						test/t/parallel_test.py \
						test/t/parallel_ordered_scan_test.py \
						test/t/parallel_bitmap_scan_test.py \
						test/t/parallel_scan_load_error_test.py \
						test/t/parallel_scan_dsm_error_test.py \
						test/t/parallel_scan_limit_dsm_test.py \
						test/t/index_build_root_split_test.py \
						test/t/index_scan_interrupt_test.py \
						test/t/pending_truncates_test.py \
						test/t/recovery_heap_verdict_test.py \
						test/t/recovery_heap_xid_binding_test.py \
						test/t/recovery_item_rollback_test.py \
						test/t/recovery_livelock_test.py \
						test/t/recovery_row_lock_test.py \
						test/t/oxid_notify_test.py \
						test/t/recovery_xid_range_test.py \
						test/t/reindex_test.py \
						test/t/reindex_concurrent_test.py \
						test/t/restartpoint_ddl_window_test.py \
						test/t/restartpoint_xids_test.py \
						test/t/tbl_check_free_extents_test.py \
						test/t/s3_test.py \
						test/t/schema_test.py \
						test/t/seq_scan_own_write_test.py \
						test/t/seq_scan_resowner_test.py \
						test/t/seq_scan_undo_test.py \
						test/t/temp_local_pool_test.py \
						test/t/wal_savepoint_buffer_test.py \
						test/t/wal_partial_update_test.py \
						test/t/toast_index_test.py \
						test/t/trigger_test.py \
						test/t/undo_cleanup_test.py \
						test/t/undo_reserved_race_test.py \
						test/t/undo_update_diff_test.py \
						test/t/undo_numa_chunks_test.py \
						test/t/unlogged_test.py \
						test/t/vacuum_test.py \
						test/t/transaction_test.py \
						test/t/page_pool_test.py \
						test/t/bitmap_partition_test.py \
						test/t/undo_image_chain_test.py \
						test/t/evict_seq_scan_race_test.py
TESTGRESCHECKS_PART_3 = test/t/pg_rewind_test.py \
						test/t/pg_rewind_in_progress_test.py \
						test/t/pg_rewind_horizons_test.py \
						test/t/pg_rewind_sys_trees_test.py
TESTGRESCHECKS_PART_4 = test/t/logical_streaming_test.py \
						test/t/logical_xid_clog_test.py \
						test/t/relnode_wraparound_test.py \
						test/t/rewind_time_test.py \
						test/t/checkpoint_version_test.py

# scripts/perf/*_perf.py -- see scripts/perf/README.md.
PERFCHECKS = $(sort $(wildcard scripts/perf/*_perf.py))

ifneq ($(VALGRIND)$(ASAN_PRELOAD),)
VALGRIND_BIN = $(CURDIR)/test/valgrind_bin
VALGRIND_REQUIREMENT = valgrind_bin
endif

PG_REGRESS_ARGS=--no-locale --inputdir=test --outputdir=test --temp-instance=./test/tmp_check
PG_ISOLATION_REGRESS_ARGS=--no-locale --inputdir=test --outputdir=test/output_iso --temp-instance=./test/tmp_check_iso

ifdef IS_DEV
override PG_CPPFLAGS += -DIS_DEV

sql/%.sql: sql/%_prod.sql sql/%_dev.sql
	@cat sql/$*_prod.sql sql/$*_dev.sql > $@
else
sql/%.sql: sql/%_prod.sql
	@cat sql/$*_prod.sql > $@
endif

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
override PG_CPPFLAGS += -I$(CURDIR)/include
include $(PGXS)

# NO_INSTALL=1 skips installation steps before running tests.
# Useful for CI environments, non-root testing, and package-managed installations.
# Example: make NO_INSTALL=1 USE_PGXS=1 installcheck
# See: https://www.postgresql.org/docs/17/extend-pgxs.html#EXTEND-PGXS-NO-INSTALL
ifdef NO_INSTALL
INSTALL_REQUIREMENT =
TEMP_INSTALL_COMMAND =
else
INSTALL_REQUIREMENT = | install
TEMP_INSTALL_COMMAND = $(with_temp_install)
endif

regresscheck: $(INSTALL_REQUIREMENT) $(VALGRIND_REQUIREMENT)
	$(pg_regress_check) \
		--temp-config test/orioledb_regression.conf \
		$(PG_REGRESS_ARGS) \
		$(REGRESSCHECKS)

regresscheck_part_1: REGRESSCHECKS_PART = $(REGRESSCHECKS_PART_1)
regresscheck_part_2: REGRESSCHECKS_PART = $(REGRESSCHECKS_PART_2)
regresscheck_part_1 regresscheck_part_2: $(INSTALL_REQUIREMENT) $(VALGRIND_REQUIREMENT)
	mkdir -p test/$@ && $(pg_regress_check) \
		--temp-config test/orioledb_regression.conf \
		$(PG_REGRESS_ARGS) --outputdir=test/$@ --temp-instance=./test/$@/tmp_check \
		$(REGRESSCHECKS_PART)

isolationcheck: $(INSTALL_REQUIREMENT) $(VALGRIND_REQUIREMENT)
	$(pg_isolation_regress_check) \
		--temp-config test/orioledb_isolation.conf \
		$(PG_ISOLATION_REGRESS_ARGS) \
		$(ISOLATIONCHECKS)

$(TESTGRESCHECKS_PART_1) $(TESTGRESCHECKS_PART_2) $(TESTGRESCHECKS_PART_3) $(TESTGRESCHECKS_PART_4): $(INSTALL_REQUIREMENT) $(VALGRIND_REQUIREMENT)
	$(TEMP_INSTALL_COMMAND) \
	python3 -W ignore::DeprecationWarning -m unittest -v $@

$(PERFCHECKS): $(INSTALL_REQUIREMENT) $(VALGRIND_REQUIREMENT)
	$(TEMP_INSTALL_COMMAND) \
	python3 -W ignore::DeprecationWarning $@

perfcheck: $(PERFCHECKS)

valgrind_bin:
	scripts/dev/valgrind_bin.sh $(VALGRIND_BIN) '$(bindir)' $(VALGRIND_CMD)

ifdef IS_DEV
installcheck: regresscheck isolationcheck testgrescheck
	echo "All checks are successful!"
else
installcheck:
	echo "Checks skipped! Build and run installcheck with IS_DEV=1"
endif # IS_DEV

else # not USE_PGXS
subdir = contrib/orioledb
top_builddir = ../..
override PG_CPPFLAGS += -I$(top_srcdir)/$(subdir)/include
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk

regresscheck: | submake-regress submake-orioledb temp-install $(VALGRIND_REQUIREMENT)
	$(pg_regress_check) \
		--temp-config $(top_srcdir)/contrib/orioledb/test/orioledb_regression.conf \
		$(PG_REGRESS_ARGS) \
		$(REGRESSCHECKS)

regresscheck_part_1: REGRESSCHECKS_PART = $(REGRESSCHECKS_PART_1)
regresscheck_part_2: REGRESSCHECKS_PART = $(REGRESSCHECKS_PART_2)
regresscheck_part_1 regresscheck_part_2: | submake-regress submake-orioledb temp-install $(VALGRIND_REQUIREMENT)
	mkdir -p test/$@ && $(pg_regress_check) \
		--temp-config $(top_srcdir)/contrib/orioledb/test/orioledb_regression.conf \
		$(PG_REGRESS_ARGS) --outputdir=test/$@ --temp-instance=./test/$@/tmp_check \
		$(REGRESSCHECKS_PART)

isolationcheck: | submake-isolation submake-orioledb temp-install $(VALGRIND_REQUIREMENT)
	$(pg_isolation_regress_check) \
		--temp-config $(top_srcdir)/contrib/orioledb/test/orioledb_isolation.conf \
		$(PG_ISOLATION_REGRESS_ARGS) \
		$(ISOLATIONCHECKS)

$(TESTGRESCHECKS_PART_1) $(TESTGRESCHECKS_PART_2) $(TESTGRESCHECKS_PART_3) $(TESTGRESCHECKS_PART_4): | submake-orioledb temp-install $(VALGRIND_REQUIREMENT)
	PG_CONFIG="$(abs_top_builddir)/tmp_install$(bindir)/pg_config" \
		$(with_temp_install) \
		python3 -m unittest -v $@

$(PERFCHECKS): | submake-orioledb temp-install $(VALGRIND_REQUIREMENT)
	PG_CONFIG="$(abs_top_builddir)/tmp_install$(bindir)/pg_config" \
		$(with_temp_install) \
		python3 $@

perfcheck: $(PERFCHECKS)

valgrind_bin: | temp-install
	scripts/dev/valgrind_bin.sh $(VALGRIND_BIN) '$(abs_top_builddir)/tmp_install$(bindir)' $(VALGRIND_CMD)

ifdef IS_DEV
check: regresscheck isolationcheck testgrescheck
	echo "All checks are successful!"
else
check:
	echo "Checks skipped! Build and run check with IS_DEV=1"
endif # IS_DEV
endif # USE_PGXS

# Retrieve the current commit hash from the Git repository.
# If the .git environment does not exist (e.g., in a Docker environment or a non-Git setup),
# fallback to a default "fake" commit hash (all zeros) to avoid errors.
COMMIT_HASH := $(shell git rev-parse HEAD 2>/dev/null)
ifeq ($(strip $(COMMIT_HASH)),)
	COMMIT_HASH := 0000000000000000000000000000000000000000
endif
override CFLAGS_SL += -DCOMMIT_HASH=$(COMMIT_HASH)

ifdef VALGRIND
# Only the server runs under Valgrind (see scripts/dev/valgrind_bin.sh):
# check_output.sh reads only the logs of postgres processes, and tracing the
# Python harness, psql and pg_regress too slows every test down for nothing.
# PG_CONFIG is cleared so that testgres takes its binaries from PG_BIN.
VALGRIND_CMD = valgrind --vgdb=yes --leak-check=no \
	--num-callers=20 --suppressions=$(CURDIR)/valgrind.supp --time-stamp=yes \
	--log-file=$(CURDIR)/pid-%p.log --trace-children=yes
override with_temp_install += USE_VALGRIND=1 \
	PGCTLTIMEOUT=3000 PG_TEST_TIMEOUT_DEFAULT=500 \
	PATH="$(VALGRIND_BIN):$$PATH" PG_BIN=$(VALGRIND_BIN) PG_CONFIG=
else ifdef ASAN_PRELOAD
# The sanitize job instruments only orioledb.so, so libasan is loaded with the
# extension, too late to intercept PostgreSQL's error longjmp: the redzones of
# the frames it skips stay poisoned and a later frame laid over them gets a
# false stack-buffer-overflow.  Preload libasan (ASAN_PRELOAD is its path)
# into the server only, as for Valgrind: in make, the Python harness, psql and
# pg_regress it makes strict_string_checks report bugs of the tools themselves.
VALGRIND_CMD = env LD_PRELOAD=$(ASAN_PRELOAD)
override with_temp_install += PGCTLTIMEOUT=900 \
	PATH="$(VALGRIND_BIN):$$PATH" PG_BIN=$(VALGRIND_BIN) PG_CONFIG=
else # not VALGRIND
override with_temp_install += PGCTLTIMEOUT=900
endif # VALGRIND

ifdef USE_DM_LOG_WRITES
override with_temp_install += USE_DM_LOG_WRITES=1
endif

orioledb_version.txt: include/orioledb.h
	@sed -n 's/^#define ORIOLEDB_VERSION "\(.*\)"/\1/p' include/orioledb.h > $@

include/utils/stopevents_data.h: include/utils/stopevents_defs.h

include/utils/stopevents_defs.h: stopevents.txt scripts/dev/stopevents_gen.py
	python3 scripts/dev/stopevents_gen.py


ifndef ORIOLEDB_PATCHSET_VERSION
ORIOLEDB_PATCHSET_VERSION=1
endif

check_patchset_version:
	@python3 scripts/dev/check_patchset_version.py $(MAJORVERSION) $(ORIOLEDB_PATCHSET_VERSION)

$(OBJS): include/utils/stopevents_defs.h check_patchset_version

all: $(PG_REWIND_EXTENSION)

# Based on coresponding src/makefiles/Makefile.(darwin/linux) in pg srcs
ifeq ($(PORTNAME), darwin)
    ifdef PGXS
        $(PG_REWIND_EXTENSION): LINK_FLAGS = -bundle -bundle_loader $(bindir)/pg_rewind
    else
        $(PG_REWIND_EXTENSION): LINK_FLAGS = -bundle -bundle_loader $(top_builddir)/src/bin/pg_rewind
    endif
    $(PG_REWIND_EXTENSION): PG_REWIND_SHLIB_LINK = $(libpq)
else
    $(PG_REWIND_EXTENSION): LINK_FLAGS = -shared $(rpath)
    $(PG_REWIND_EXTENSION): PG_REWIND_LDFLAGS_SL = $(LDFLAGS_SL)
    $(PG_REWIND_EXTENSION): PG_REWIND_SHLIB_LINK = $(SHLIB_LINK)
endif

$(PG_REWIND_EXTENSION): CPPFLAGS += -I$(includedir) -DFRONTEND=1
# Keep LDFLAGS_SL after sources so --as-needed retains sanitizer runtimes.
$(PG_REWIND_EXTENSION): $(PG_REWIND_EXTENSION_SOURCES) \
	$(wildcard include/*.h include/*/*.h)
	$(CC) $(CFLAGS) $(CPPFLAGS) $(LDFLAGS) $(filter %.c,$^) $(LINK_FLAGS) $(PG_REWIND_LDFLAGS_SL) $(PG_REWIND_SHLIB_LINK) -o $@

install: install-pg-rewind-ext
install-pg-rewind-ext: $(PG_REWIND_EXTENSION)
	$(MKDIR_P) '$(DESTDIR)$(pkglibdir)'
	$(INSTALL_SHLIB) $< '$(DESTDIR)$(pkglibdir)/$(PG_REWIND_EXTENSION)'

uninstall-pg-rewind-ext:
	rm -f '$(DESTDIR)$(pkglibdir)/$(PG_REWIND_EXTENSION)'
uninstall: uninstall-pg-rewind-ext

submake-regress:
	$(MAKE) -C $(top_builddir)/src/test/regress all

submake-isolation:
	$(MAKE) -C $(top_builddir)/src/test/isolation all

submake-orioledb:
	$(MAKE) -C $(top_builddir)/contrib/orioledb

testgrescheck: $(TESTGRESCHECKS_PART_1) $(TESTGRESCHECKS_PART_2) $(TESTGRESCHECKS_PART_3) $(TESTGRESCHECKS_PART_4)

testgrescheck_part_1: $(TESTGRESCHECKS_PART_1)

testgrescheck_part_2: $(TESTGRESCHECKS_PART_2)

testgrescheck_part_3: $(TESTGRESCHECKS_PART_3)

testgrescheck_part_4: $(TESTGRESCHECKS_PART_4)

temp-install: EXTRA_INSTALL=contrib/orioledb

orioledb.typedefs: $(OBJS)
	./scripts/dev/typedefs_gen.py

pgindent: orioledb.typedefs
	pgindent --typedefs=orioledb.typedefs \
	src/*.c \
	src/*/*.c \
	include/*.h \
	include/*/*.h

yapf:
	yapf -i test/t/*.py
	yapf -i test/integration/*.py
	yapf -i *.py
	yapf -i ci/*.py
	yapf -i scripts/dev/*.py
	yapf -i scripts/perf/*.py
	yapf -i scripts/release/*.py

.PHONY: submake-orioledb submake-regress check \
	regresscheck isolationcheck testgrescheck perfcheck pgindent valgrind_bin \
	regresscheck_part_1 regresscheck_part_2 \
	$(TESTGRESCHECKS_PART_1) $(TESTGRESCHECKS_PART_2) $(TESTGRESCHECKS_PART_3) \
	$(TESTGRESCHECKS_PART_4) \
	$(PERFCHECKS)
