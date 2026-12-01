#!/bin/bash
#
# Runs testgrescheck_part_1 over and over until evict_stale_descr_test
# fails or orioledb.debug_check_extent_alloc catches a file extent handed
# out twice.  The test runs inside the whole part on purpose: on CI it only
# ever failed alongside the other tests of the part.

set -u
export PATH="$GITHUB_WORKSPACE/pgsql/bin:$GITHUB_WORKSPACE/python3-venv/bin:$PATH"

ulimit -c unlimited -S
mkdir -p /tmp/cores-$GITHUB_SHA-$TIMESTAMP
sudo sh -c "echo \"/tmp/cores-$GITHUB_SHA-$TIMESTAMP/%t_%p.core\" > /proc/sys/kernel/core_pattern"

[ -f /var/log/system.log ] && syslogfile=/var/log/system.log || syslogfile=/var/log/syslog
grep -c oom-kill $syslogfile > ./ooms.tmp 2>/dev/null || echo 0 > ./ooms.tmp

cd orioledb
mkdir -p hunt
PASSES=${PASSES:-4}
for pass in $(seq 1 "$PASSES"); do
	echo "=== pass $pass of $PASSES"
	rm -rf test/tmp_check_t
	start=$(date +%s)
	make USE_PGXS=1 IS_DEV=1 -k testgrescheck_part_1 -j $(nproc) \
		> hunt/part1_pass$pass.log 2>&1
	echo "pass $pass took $(( $(date +%s) - start )) s"
	grep -aE "^(FAIL|ERROR): " hunt/part1_pass$pass.log | sort | uniq -c

	caught=$(grep -lE "extent \([0-9]+, [0-9]+\) of tree" \
			 test/tmp_check_t/*/logs/postgresql.log 2>/dev/null)
	if [ -n "$caught" ]; then
		echo "=== debug_check_extent_alloc fired:"
		grep -hE "PANIC|extent \([0-9]+, [0-9]+\) of tree" $caught | head -20
		exit 1
	fi
	if grep -aqE "^(FAIL|ERROR): test_write_through_a_reassigned_meta_page" \
		hunt/part1_pass$pass.log; then
		echo "=== evict_stale_descr_test failed:"
		grep -aA25 -E "^(FAIL|ERROR): test_write_through_a_reassigned_meta_page" \
			hunt/part1_pass$pass.log
		exit 1
	fi
done
echo "=== no failure in $PASSES passes"
