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
