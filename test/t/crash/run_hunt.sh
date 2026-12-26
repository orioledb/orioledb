#!/usr/bin/env bash
# Run the bank-account stress test N times under the standard
# chaos config and summarize per-trial outcomes.
#
# Usage:
#   ./test/t/crash/run_hunt.sh [TRIALS] [INSTANCE]
#   INSTANCE: argument 2, else RR_INSTANCE from the environment, else
#   bank_hunt.  `make bankcrashcheck RR_INSTANCE=<name>` passes RR_INSTANCE.
#
# Env overrides (all optional; defaults match the production-style hunt):
#   RR_WRITERS=20  RR_ACCOUNTS=100  RR_DURATION=15  RR_ROLLBACKERS=0
#   RR_ASSERT_PERIOD=<seconds between assertion firings; default RR_DURATION/3>
#   RR_ASSERT_INJECTIONS=commit_assert
#   RR_REPLICAS=1
#   RR_KILL_POSTMASTER=1  RR_KILL_POSTMASTER_INTERVAL=<seconds; default RR_DURATION/3>
#   RR_TEST_BRIDGE=0  (1 = add a GIN bridge index on token_arr and verify it)
#   RR_PANIC_FATAL=0  RR_SAVE_ALL_LOGS=0  TIMEOUT=90
#
# Stop-event names (RR_ASSERT_INJECTIONS / RR_ERROR_INJECTIONS) use the
# underscore form registered in stopevents.txt, e.g. commit_assert,
# before_pre_commit_wal_finish, set_csn, wal_flush.
#
# Standard output: the `[config]` line, one `t=` line per trial and the
# `[done]` line.  A failed plan check puts its `[plan-check trial=N FAIL]`
# lines before the `t=` line of that trial.  After the `t=` line of a trial
# that is not clean (BUG, ERROR, TIMEOUT), the complete captured output of
# that trial, so that a CI job log shows the cause.  python3 runs unbuffered
# (-u), thus a trial that `timeout` kills loses no output.
#
# Output: /tmp/hunt_<instance>.log
#   - One header per trial: === trial N (Ts s, writes=W) ===
#   - If clean: just "clean"
#   - If buggy: every [diag], [explain ...], and `invariant violations:`
#     line from the trial's stdout. The [explain ...] lines prove which
#     scan answered each diagnostic query (sk-forced => SK index-only,
#     pk-forced => PK seq scan).
#   - Per-trial plan-check: `[plan-check trial=N PASS]` if every
#     `[explain sk-forced ...]` block used `o_bank_account_token_uniq`
#     AND every `[explain pk-forced ...]` block used `Seq Scan on
#     o_bank_account` (and did NOT leak into the SK index path).
#     Otherwise one `[plan-check trial=N FAIL] <label> <reason>` line
#     per broken expectation. Catches planner regressions where a
#     "forced" GUC combination silently lets the planner fall back to
#     the wrong tree, which would invalidate the PK-vs-SK diagnostic
#     conclusions downstream.
#   - End of file: `[plan-check summary] P/N trials passed`.

set -u

TRIALS=${1:-1}
INSTANCE=${2:-${RR_INSTANCE:-bank_hunt}}

REPO_ROOT=$(cd "$(dirname "$0")/../../.." && pwd)

# Activate a venv only when VENV_ACTIVATE is explicitly set; otherwise run
# against whatever python3 is already on PATH (no venv). A set-but-missing
# path is still an error, to catch typos.
if [ -n "${VENV_ACTIVATE:-}" ]; then
	source "$VENV_ACTIVATE"
fi

# Trial parameters (env-overridable)
: "${RR_WRITERS:=20}"
: "${RR_ACCOUNTS:=100}"
: "${RR_DURATION:=15}"
: "${RR_ROLLBACKERS:=0}"
: "${RR_ERROR_INJECTIONS:=NONE}"
: "${RR_ASSERT_INJECTIONS:=NONE}"
: "${RR_ASSERT_PERIOD:=$((RR_DURATION / 3))}"
: "${RR_REPLICAS:=1}"
: "${RR_KILL_POSTMASTER:=1}"
: "${RR_KILL_POSTMASTER_INTERVAL:=$((RR_DURATION / 3))}"
: "${RR_PANIC_FATAL:=0}"
: "${RR_SAVE_ALL_LOGS:=0}"
: "${RR_TEST_BRIDGE:=0}"
: "${TIMEOUT:=90}"

export RR_WRITERS RR_ACCOUNTS RR_DURATION RR_ROLLBACKERS \
	RR_ERROR_INJECTIONS RR_ASSERT_INJECTIONS RR_ASSERT_PERIOD \
	RR_REPLICAS RR_KILL_POSTMASTER RR_KILL_POSTMASTER_INTERVAL \
	RR_PANIC_FATAL RR_SAVE_ALL_LOGS RR_TEST_BRIDGE

LOG=/tmp/hunt_${INSTANCE}.log
rm -f "$LOG"

cd "$REPO_ROOT"

CONFIG_LINE="[config] trials=$TRIALS instance=$INSTANCE writers=$RR_WRITERS \
accounts=$RR_ACCOUNTS duration=$RR_DURATION rollbackers=$RR_ROLLBACKERS \
error_injections=$RR_ERROR_INJECTIONS \
assert_period=$RR_ASSERT_PERIOD assert_injections=$RR_ASSERT_INJECTIONS \
replicas=$RR_REPLICAS \
kill_postmaster=$RR_KILL_POSTMASTER kill_postmaster_interval=$RR_KILL_POSTMASTER_INTERVAL \
test_bridge=$RR_TEST_BRIDGE \
panic_fatal=$RR_PANIC_FATAL timeout=${TIMEOUT}s log=$LOG"
echo "$CONFIG_LINE"
# Record the config (incl. error_injections) at the top of the log file too.
echo "$CONFIG_LINE" >> "$LOG"

# Per-trial plan-check: assert that every sk-forced query actually used
# the token unique SK index, every gin-forced query used the GIN bridge
# index o_token_to_id, and every pk-forced query read the PK
# btree -- either via Seq Scan or orioledb's primary-index scan
# (o_bank_account_pkey) -- and did NOT leak into the SK token index.
# Emits PASS or one FAIL line per broken expectation. The verifier
# operates on the trial's captured stdout regardless of clean/buggy
# outcome.
verify_explain_plans() {
	local out=$1
	local trial=$2
	local fails
	fails=$(awk -v trial="$trial" '
		match($0, /^\[explain (sk-forced|pk-forced|gin-forced) [^]]+\] /) {
			header = substr($0, RSTART, RLENGTH - 1)
			plans[header] = plans[header] substr($0, RSTART + RLENGTH) "\n"
		}
		END {
			for (h in plans) {
				p = plans[h]
				# gin-forced is a bridge-index diagnostic (token_arr @> ...):
				# it must be answered by the GIN bridge index o_token_to_id
				# (a Bitmap Index Scan wrapped in Custom Scan (o_scan)),
				# never a seq-scan fallback.
				kind = (index(h, "gin-forced") ? "gin" : (index(h, "sk-forced") ? "sk" : "pk"))
				idx_used = (index(p, "o_bank_account_token_uniq") > 0)
				gin_used = (index(p, "o_token_to_id") > 0)
				# A pk-forced query is PK-authoritative if it read the
				# primary tree by EITHER path: a plain Seq Scan, or
				# orioledb`s primary-index scan (Custom Scan (o_scan) ->
				# Forward/Backward index scan of: o_bank_account_pkey).
				# pg18 prefers the latter for id-ordered/DISTINCT-id
				# queries since the pkey scan supplies the ordering for
				# free; both still read the PK, not the SK token index.
				pk_used = (index(p, "Seq Scan on o_bank_account") > 0) ||
				          (index(p, "o_bank_account_pkey") > 0)
				if (kind == "gin" && !gin_used) {
					print "[plan-check trial=" trial " FAIL] " h \
					      " did NOT use the GIN bridge index o_token_to_id"
				}
				if (kind == "sk" && !idx_used) {
					print "[plan-check trial=" trial " FAIL] " h \
					      " did NOT use o_bank_account_token_uniq"
				}
				if (kind == "pk") {
					if (!pk_used)
						print "[plan-check trial=" trial " FAIL] " h \
						      " missing PK scan (Seq Scan or o_bank_account_pkey)"
					if (idx_used)
						print "[plan-check trial=" trial " FAIL] " h \
						      " leaked into SK index path"
				}
			}
		}
	' <<< "$out")
	if [ -n "$fails" ]; then
		echo "$fails" >> "$LOG"
		echo "$fails"
		return 1
	fi
	echo "[plan-check trial=$trial PASS]" >> "$LOG"
	return 0
}

plan_pass=0
plan_fail=0
n_clean=0
n_bug=0
n_timeout=0
n_error=0

for trial in $(seq 1 "$TRIALS"); do
	t0=$(date +%s)
	out=$(timeout "$TIMEOUT" env RR_INSTANCE="$INSTANCE" \
		python3 -u -m unittest \
		test.t.crash.rr_stress_test.RrStressTest.test_bank_account_invariant \
		2>&1)
	rc=$?
	dt=$(( $(date +%s) - t0 ))
	w=$(echo "$out" | grep -oE 'writes=[0-9]+' | head -1 | cut -d= -f2)
	v=$(echo "$out" | grep -E 'invariant violations: \[' | head -1)

	# Classify trial outcome based on the test process exit code AND
	# whether an invariant-violation line was emitted:
	#   rc=124            -> TIMEOUT (`timeout` killed the process;
	#                       almost always means a hang in test setup
	#                       or in replica.catchup() / sub.catchup())
	#   rc=0              -> clean   (unittest passed every assertion,
	#                       including replica invariants -- they all
	#                       feed into the same violations list)
	#   rc!=0 AND $v set  -> BUG     (test asserted on a non-empty
	#                       violations list)
	#   rc!=0 AND $v empty -> ERROR  (test framework reported a failure
	#                       but emitted no recognized violation -- the
	#                       trial died before reaching the diagnostic
	#                       phase, e.g. primary failed to start because
	#                       a previous trial left an orphan on the port)
	if [ "$rc" -eq 124 ]; then
		status=TIMEOUT
		n_timeout=$((n_timeout + 1))
	elif [ "$rc" -eq 0 ]; then
		status=clean
		n_clean=$((n_clean + 1))
	elif [ -n "$v" ]; then
		status=BUG
		n_bug=$((n_bug + 1))
	else
		status=ERROR
		n_error=$((n_error + 1))
	fi

	echo "=== trial $trial (${dt}s, writes=${w:-?}, exit=$rc, status=$status) ===" >> "$LOG"
	# Dump the resolved stop-event set the test actually armed this trial
	# (RR_ERROR_INJECTIONS=ALL expands to the full error_chaos list inside the
	# test; this records the exact names so the log is self-describing).
	echo "$out" | grep -oE "stopevents=[0-9]+ list=\[[^]]*\]" | head -1 >> "$LOG"
	case "$status" in
		clean)
			echo "clean" >> "$LOG"
			;;
		BUG)
			echo "$out" \
				| grep -E "\[diag\]|\[explain |invariant violations" \
				>> "$LOG"
			;;
		TIMEOUT)
			echo "TIMEOUT after ${dt}s (TIMEOUT=${TIMEOUT}s) -- last 30 lines of stdout:" >> "$LOG"
			echo "$out" | tail -30 >> "$LOG"
			;;
		ERROR)
			echo "ERROR exit=$rc (no invariant violation; setup/runtime failure) -- last 30 lines of stdout:" >> "$LOG"
			echo "$out" | tail -30 >> "$LOG"
			;;
	esac

	if verify_explain_plans "$out" "$trial"; then
		plan_pass=$((plan_pass + 1))
		pc=plan-OK
	else
		plan_fail=$((plan_fail + 1))
		pc=plan-FAIL
	fi
	printf 't=%02d %2ss W=%s %-7s %s\n' "$trial" "${dt}" "${w:-?}" \
		"$status" "$pc"
	if [ "$status" != clean ]; then
		printf '%s\n' "$out"
	fi
done

echo "HUNT-DONE" >> "$LOG"
echo "[summary] clean=${n_clean} BUG=${n_bug} TIMEOUT=${n_timeout} ERROR=${n_error}" >> "$LOG"
echo "[plan-check summary] ${plan_pass}/${TRIALS} trials passed" >> "$LOG"
echo "[done] $LOG  trials: clean=${n_clean} BUG=${n_bug} TIMEOUT=${n_timeout} ERROR=${n_error}  plan-check: ${plan_pass}/${TRIALS} pass"

# Fail (non-zero) if any trial was BUG/ERROR/TIMEOUT or a plan-check failed,
# so `make bankcrashcheck` / the bank_account_crash CI check goes red unless
# the whole hunt was clean.
exit $(( n_bug || n_error || n_timeout || plan_fail ))
