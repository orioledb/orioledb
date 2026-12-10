#!/bin/bash
# Local stand-in for an Antithesis checkpoint-recovery run: random node
# kills/stops/pauses of the database, then (like an eventually_ command) kill
# the driver and run the final verification.  Compares with and without undofs.
#   fault-loop.sh <undofs|plain> <iterations> <image-tag> [platform]
# Run from anywhere; results go to $RESULTS (default test/antithesis/target/loop-results).
set -u
mode=$1 iters=$2 tag=$3 platform=${4:-linux/arm64}
here=$(cd "$(dirname "$0")" && pwd)
antithesis=$(cd "$here/../../.." && pwd)
results=${RESULTS:-$antithesis/target/loop-results}
cfg='workload/checkpoint-recovery'
[ "$mode" = undofs ] && cfg="$cfg workload/undofs"
ref=${ORIOLEDB_REF:-main}
mk() { make -s -C "$antithesis" "$@" CFG="$cfg" ORIOLEDB_REF=$ref PLATFORM=$platform IMAGE_TAG=$tag; }
rnd() { echo $(($1 + RANDOM % ($2 - $1 + 1))); }
ready() {
	local t=0
	until docker exec orioledb pg_isready -q -h localhost -U jepsen -d jepsen 2>/dev/null; do
		sleep 2; t=$((t + 2))
		[ "$(docker inspect -f '{{.State.Running}}' orioledb)" = true ] || return 1
		[ $t -ge 180 ] && return 1
	done
	return 0
}
fault() {	# one database fault; returns 1 if the database did not come back
	local r=$((RANDOM % 100))
	if [ $r -lt 45 ]; then
		echo "$(date +%T) kill"; docker kill orioledb >/dev/null
	elif [ $r -lt 70 ]; then
		echo "$(date +%T) stop"; docker stop -t 30 orioledb >/dev/null
	else
		local p; p=$(rnd 1 6)
		echo "$(date +%T) pause ${p}s"; docker pause orioledb >/dev/null
		sleep "$p"; docker unpause orioledb >/dev/null
		return 0
	fi
	docker start orioledb >/dev/null
	ready || { echo "$(date +%T) NOT READY"; return 1; }
	echo "$(date +%T) ready"
}

for i in $(seq 1 "$iters"); do
	out=$results/$mode-$i
	rm -rf "$out"; mkdir -p "$out"
	mk down >/dev/null 2>&1
	JEPSEN_TIME_LIMIT=900 mk up ARGS_UP='--detach --no-build' >"$out/up.log" 2>&1
	until [ "$(docker inspect -f '{{.State.Status}}' checkpoint-recovery-client 2>/dev/null)" = running ]; do
		if [ "$(docker inspect -f '{{.State.Status}}' checkpoint-recovery-initializer 2>/dev/null)" = exited ] &&
			[ "$(docker inspect -f '{{.State.ExitCode}}' checkpoint-recovery-initializer)" != 0 ]; then
			echo "initializer failed" >"$out/events"; break
		fi
		sleep 2
	done

	alive=1
	{
		end=$((SECONDS + $(rnd 30 180)))
		while [ $SECONDS -lt $end ] && [ $alive = 1 ]; do
			sleep "$(rnd 3 20)"
			fault || alive=0
		done
		# often end right after a restart, as the Antithesis mismatch did
		if [ $alive = 1 ] && [ $((RANDOM % 2)) = 0 ]; then
			fault || alive=0
			sleep "$(rnd 0 3)"
		fi
		echo "$(date +%T) kill driver, final verification"
	} >>"$out/events"
	docker kill checkpoint-recovery-client >/dev/null 2>&1

	net=$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' orioledb)
	img=$(docker inspect -f '{{.Config.Image}}' checkpoint-recovery-client)
	timeout 900 docker run --rm --platform "$platform" --network "$net" \
		-v checkpoint_recovery_runtime_state:/runtime-state \
		-e UNDOFS="$([ "$mode" = undofs ] && echo 1 || echo 0)" -e RUNTIME_STATE_DIR=/runtime-state \
		-e JEPSEN_NODE=orioledb -e JEPSEN_POSTGRES_USER=jepsen -e JEPSEN_POSTGRES_PASSWORD=pw \
		--entrypoint /opt/antithesis/test/v1/orioledb-checkpoint-recovery/eventually_checkpoint-recovery-final \
		"$img" >"$out/final.log" 2>&1
	final_rc=$?

	docker logs orioledb >"$out/orioledb.log" 2>&1
	docker logs checkpoint-recovery-client >"$out/client.log" 2>&1
	docker run --rm -v checkpoint_recovery_runtime_state:/s alpine cat /s/undofs-rollback.log >"$out/rollback.log" 2>/dev/null

	failed=$(grep -oE '"id":"[^"]*"|"condition":(true|false)' "$out/final.log" | paste - - |
		grep '"condition":false' | grep -vE 'multiple boots|checkpoint was interrupted|generation changed|recovery probe|post-recovery|DDL continued|canary|undid un-fsynced' |
		sed 's/.*"id":"\([^"]*\)".*/\1/' | paste -sd ';' -)
	traps=$(grep -hoE 'TRAP: failed Assert\("[^"]*"\), File: "[^"]*", Line: [0-9]+|PANIC: .*' "$out/orioledb.log" | sort | uniq -c | paste -sd ';' -)
	errs=$(grep -hoE '(target/shadow mismatch|preloaded working set is too small|Execution error[^.]*)' "$out/final.log" | sort -u | paste -sd ';' -)
	nfault=$(grep -cE ' (kill|stop|pause)' "$out/events")
	nroll=$(grep -cE '[1-9][0-9]* writes undone' "$out/rollback.log" 2>/dev/null)
	printf '%s %2d faults=%-2s rollbacks_with_undo=%-2s final_rc=%s | failed: %s | traps: %s | errors: %s\n' \
		"$mode" "$i" "$nfault" "${nroll:-0}" "$final_rc" "${failed:-none}" "${traps:-none}" "${errs:-none}" |
		tee -a "$results/summary-$mode.txt"
	if [ "$final_rc" != 0 ] && [ "${KEEP_ON_FAIL:-0}" = 1 ]; then
		echo "keeping the failed stack of $mode-$i for inspection"
		exit 1
	fi
done
mk down >/dev/null 2>&1
