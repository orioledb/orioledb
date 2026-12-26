#!/usr/bin/env python3
# coding: utf-8

import unittest

from . import rr_stress_test

# Lines of the primary postgresql.log of a trial of 2026-12-18, in the
# format of the stress test.
STOP_EVENT_PANIC = ('2026-12-18 08:53:02.046 GMT [520937] PANIC:  stop event '
                    '"before_xlog_insert" fired')
# A failed Assert of a CI run of sqlsmith on 2026-12-15.  No stop event set
# it.
TRAP = ('TRAP: failed Assert("desc->smgr.array.filesAllocated > 0"), '
        'File: "src/btree/io.c", Line: 364, PID: 25144')
# A PANIC of orioledb that no stop event wrote.
UNEXPECTED_PANIC = ('PANIC:  corrupted undo chain: location 0 links to '
                    'non-decreasing location 8')
# Other lines of the log of that trial: an error injection that fired as an
# error, with its statement, and two statements.
LOG_BEGIN = '2026-12-18 08:52:41.448 GMT [520985] LOG:  statement: BEGIN'
ERROR_STOP_EVENT = ('2026-12-18 08:52:41.448 GMT [520950] ERROR:  stop event '
                    '"pk_mutated_pre_wal" fired')
ERROR_STATEMENT = ('2026-12-18 08:52:41.448 GMT [520950] STATEMENT:  '
                   'UPDATE o_bank_account SET balance = 1002,     token = 15 '
                   'WHERE id = 29')
LOG_STATEMENT = ('2026-12-18 08:52:41.449 GMT [520996] LOG:  statement: '
                 'SELECT min(id), max(id) FROM o_bank_account')
# The lines of backend 3576552 from line 3274999 to line 3275007 of a saved
# primary log of 2026-12-15.  The stop event `set_csn` is on the commit path
# and on the abort path: it fires three times, then the error stack of the
# backend is full.
SET_CSN_ERROR = ('2026-12-15 12:36:32.023 GMT [3576552] ERROR:  stop event '
                 '"set_csn" fired')
ERRORDATA_PANIC = ('2026-12-15 12:36:32.023 GMT [3576552] PANIC:  '
                   'ERRORDATA_STACK_SIZE exceeded')
# Lines 570273 and 570275 of a saved primary log of 2026-12-03: the largest
# delay of the saved logs, 4 ms.
SET_CSN_ERROR_4MS = ('2026-12-03 19:18:18.078 GMT [1647109] ERROR:  stop '
                     'event "set_csn" fired')
ERRORDATA_PANIC_4MS = ('2026-12-03 19:18:18.082 GMT [1647109] PANIC:  '
                       'ERRORDATA_STACK_SIZE exceeded')
# Lines 465148 and 465162 of a saved primary log of 2026-12-09: a stop event
# ERROR of backend 385193 and the PANIC of backend 385204, in the same
# millisecond.
OTHER_BACKEND_STOP_EVENT = ('2026-12-09 13:56:35.265 GMT [385193] ERROR:  '
                            'stop event "set_csn" fired')
OTHER_BACKEND_PANIC = ('2026-12-09 13:56:35.265 GMT [385204] PANIC:  '
                       'ERRORDATA_STACK_SIZE exceeded')
# Line 3240552 of the log of ERRORDATA_PANIC: a stop event ERROR of the same
# backend, 2.089 s before the PANIC.
OLD_STOP_EVENT = ('2026-12-15 12:36:29.934 GMT [3576552] ERROR:  stop event '
                  '"update_pk_done_pre_sk" fired')
# SET_CSN_ERROR with a time 4 ms after ERRORDATA_PANIC.  No saved log has a
# stop event ERROR after the PANIC of its backend: the backend is dead.
LATER_STOP_EVENT = ('2026-12-15 12:36:32.027 GMT [3576552] ERROR:  stop event '
                    '"set_csn" fired')
# UNEXPECTED_PANIC with the prefix of SET_CSN_ERROR.
PREFIXED_UNEXPECTED_PANIC = ('2026-12-15 12:36:32.023 GMT [3576552] ' +
                             UNEXPECTED_PANIC)


class UnexpectedCrashTest(unittest.TestCase):
	"""The rule of the final check of the stress test for the primary log:
	each crash line (PANIC or TRAP) that no stop event set is a defect."""

	def test_stop_event_panic_gives_no_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines([STOP_EVENT_PANIC])

		self.assertEqual(unexpected, [])

	def test_failed_assert_gives_a_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines([TRAP])

		self.assertEqual(unexpected, [TRAP])

	def test_panic_without_stop_event_gives_a_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines([UNEXPECTED_PANIC])

		self.assertEqual(unexpected, [UNEXPECTED_PANIC])

	def test_stop_event_panic_and_defect_in_one_log(self):
		unexpected = rr_stress_test._unexpected_crash_lines(
		    [STOP_EVENT_PANIC, UNEXPECTED_PANIC])

		self.assertEqual(unexpected, [UNEXPECTED_PANIC])

	def test_log_without_crash_line_gives_no_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines(
		    [LOG_BEGIN, LOG_STATEMENT])

		self.assertEqual(unexpected, [])

	def test_error_injection_with_all_lines_of_the_log(self):
		# The lines 2244, 2246, 2247 and 2248 of the saved log, in that order.
		lines = [LOG_BEGIN, ERROR_STOP_EVENT, ERROR_STATEMENT, LOG_STATEMENT]

		unexpected = rr_stress_test._unexpected_crash_lines(lines)

		self.assertEqual(unexpected, [])

	def test_error_stack_panic_after_stop_event_gives_no_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines(
		    [ERRORDATA_PANIC], [SET_CSN_ERROR, SET_CSN_ERROR, SET_CSN_ERROR])

		self.assertEqual(unexpected, [])

	def test_error_stack_panic_4ms_after_stop_event_gives_no_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines(
		    [ERRORDATA_PANIC_4MS], [SET_CSN_ERROR_4MS])

		self.assertEqual(unexpected, [])

	def test_error_stack_panic_without_stop_event_gives_a_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines([ERRORDATA_PANIC])

		self.assertEqual(unexpected, [ERRORDATA_PANIC])

	def test_error_stack_panic_after_stop_event_of_other_backend_gives_a_violation(
	        self):
		unexpected = rr_stress_test._unexpected_crash_lines(
		    [OTHER_BACKEND_PANIC], [OTHER_BACKEND_STOP_EVENT])

		self.assertEqual(unexpected, [OTHER_BACKEND_PANIC])

	def test_error_stack_panic_after_old_stop_event_gives_a_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines([ERRORDATA_PANIC],
		                                                    [OLD_STOP_EVENT])

		self.assertEqual(unexpected, [ERRORDATA_PANIC])

	def test_error_stack_panic_before_stop_event_gives_a_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines([ERRORDATA_PANIC],
		                                                    [LATER_STOP_EVENT])

		self.assertEqual(unexpected, [ERRORDATA_PANIC])

	def test_other_panic_after_stop_event_gives_a_violation(self):
		unexpected = rr_stress_test._unexpected_crash_lines(
		    [PREFIXED_UNEXPECTED_PANIC], [SET_CSN_ERROR])

		self.assertEqual(unexpected, [PREFIXED_UNEXPECTED_PANIC])
