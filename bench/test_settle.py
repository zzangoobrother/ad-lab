"""settle.py의 판정과 데이터 생성 테스트. Docker 없이 돈다."""
import datetime
import json
import contextlib
import io
import pathlib
import tempfile
import types
import unittest
from unittest import mock

import settle

A, B, TODAY = '2026-12-29', '2026-12-30', '2027-01-01'


def expected_of():
    # i1과 i3은 날짜만 다르고 금액이 같다
    return {'i1': (A, 10_000), 'i2': (A, 12_345), 'i3': (B, 10_000)}


def ledger_of():
    return [(1, 'i1', 'CHARGE', 10_000, A), (2, 'i2', 'CHARGE', 12_345, A), (3, 'i3', 'CHARGE', 10_000, B)]


def statement(charge, late=(0, 0), adjustment=(0, 0), total=None, krw=None):
    total = charge[1] + late[1] + adjustment[1] if total is None else total
    return {'charge': charge, 'late': late, 'adjustment': adjustment, 'total_milli': total,
            'total_krw': settle.half_up_krw(total) if krw is None else krw}


def closed():
    return ([(1, A), (2, A), (3, B)],
            {A: statement((2, 22_345)), B: statement((1, 10_000))})


LISTS = ('missing', 'unexpected', 'duplicated', 'wrong_statement', 'wrong_totals')


class VerifyTest(unittest.TestCase):

    def check(self, expected=None, ledger=None, entries=None, statements=None):
        default_entries, default_statements = closed()
        return settle.verify(expected or expected_of(), ledger or ledger_of(),
                             default_entries if entries is None else entries,
                             default_statements if statements is None else statements)

    def test_matching_data_has_no_difference(self):
        found = self.check()

        self.assertEqual([found[key] for key in LISTS], [[]] * 5)
        self.assertEqual(found['difference_milli_krw'], 0)
        self.assertTrue(settle.clean(found))

    def test_swapped_rows_of_the_same_amount_are_caught(self):
        found = self.check(entries=[(1, B), (2, A), (3, A)])

        self.assertEqual(found['wrong_statement'], ['i1', 'i3'])
        # 합계는 그대로라 합계만 맞추면 놓친다
        self.assertEqual(found['difference_milli_krw'], 0)
        self.assertFalse(settle.clean(found))

    def test_one_missing_assignment_is_caught(self):
        found = self.check(entries=[(1, A), (3, B)])

        self.assertEqual(found['missing'], ['i2'])
        self.assertEqual(found['wrong_totals'], [f'{A}:charge'])

    def test_missing_ledger_row_is_caught(self):
        found = self.check(ledger=ledger_of()[:2], entries=[(1, A), (2, A)],
                           statements={A: statement((2, 22_345)), B: statement((0, 0))})

        self.assertEqual(found['missing'], ['i3'])

    def test_wrong_business_date_is_caught(self):
        ledger = ledger_of()
        ledger[1] = (2, 'i2', 'CHARGE', 12_345, B)

        found = self.check(ledger=ledger)

        self.assertEqual(found['missing'], ['i2'])
        self.assertEqual(found['unexpected'], ['i2'])

    def test_wrong_amount_is_caught(self):
        ledger = ledger_of()
        ledger[0] = (1, 'i1', 'CHARGE', 10_001, A)

        found = self.check(ledger=ledger)

        self.assertEqual(found['unexpected'], ['i1'])
        self.assertEqual(found['missing'], ['i1'])

    def test_wrong_stored_total_alone_is_caught(self):
        entries, statements = closed()
        statements[A] = statement((2, 22_345), total=22_344)

        found = self.check(entries=entries, statements=statements)

        self.assertEqual(found['wrong_totals'], [f'{A}:total_milli'])
        self.assertEqual([found[key] for key in LISTS[:-1]], [[]] * 4)
        self.assertEqual(found['difference_milli_krw'], 1)

    def test_wrong_krw_is_caught(self):
        entries, statements = closed()
        statements[B] = statement((1, 10_000), krw=11)

        self.assertEqual(self.check(entries=entries, statements=statements)['wrong_totals'], [f'{B}:total_krw'])

    def test_rounding_is_half_up_away_from_zero(self):
        self.assertEqual([settle.half_up_krw(value) for value in (1_499, 1_500, -1_499, -1_500)], [1, 2, -1, -2])

    def test_earlier_date_in_a_later_statement_is_late(self):
        expected = {'i1': (A, 10_000), 'i3': (B, 10_000)}
        ledger = [(1, 'i1', 'CHARGE', 10_000, A), (3, 'i3', 'CHARGE', 10_000, B)]

        found = settle.verify(expected, ledger, [(1, B), (3, B)],
                              {B: statement((1, 10_000), late=(1, 10_000))})

        self.assertTrue(settle.clean(found))

    def test_today_rows_stay_unassigned(self):
        expected = {**expected_of(), 'now': (TODAY, 9_999)}
        ledger = ledger_of() + [(4, 'now', 'CHARGE', 9_999, TODAY)]
        entries, statements = closed()

        self.assertTrue(settle.clean(settle.verify(expected, ledger, entries, statements)))
        self.assertEqual(settle.verify(expected, ledger, entries + [(4, B)], statements)['wrong_statement'], ['now'])

    def test_rows_outside_the_truth_and_duplicates_are_caught(self):
        ledger = ledger_of() + [(4, 'i1', 'CHARGE', 10_000, A), (5, 'ghost', 'CHARGE', 1, A)]
        entries, statements = closed()

        found = settle.verify(expected_of(), ledger, entries + [(1, A), (9, A)], statements)

        self.assertIn('i1', found['duplicated'])
        self.assertIn('entry:1', found['duplicated'])
        self.assertIn('ghost', found['unexpected'])
        self.assertIn('entry:9', found['unexpected'])

    def test_accepts_one_pass_iterables(self):
        entries, statements = closed()

        self.assertTrue(settle.clean(settle.verify(expected_of(), iter(ledger_of()), iter(entries), statements)))

    def test_clean_reads_the_summarized_form_too(self):
        empty = {key: {'count': 0, 'first': []} for key in LISTS}

        self.assertTrue(settle.clean({**empty, 'difference_milli_krw': 0}))
        self.assertFalse(settle.clean({**empty, 'missing': {'count': 1, 'first': ['x']}, 'difference_milli_krw': 0}))
        self.assertFalse(settle.clean({**empty, 'difference_milli_krw': -1}))
        self.assertFalse(settle.clean(None))


class CheckLedgerTest(unittest.TestCase):

    def test_drain_does_not_read_settlement_tables(self):
        # 변경 전 jar의 DB에는 정산 표가 없다
        def query(sql, path):
            self.assertNotIn('billing_statement', sql)
            return iter([['1', 'i1', 'CHARGE', '10000', A]])

        with mock.patch.object(settle, 'query_file', query), \
                mock.patch.object(settle, 'statement_rows', side_effect=AssertionError):
            found = settle.check_ledger(pathlib.Path('.'), {'i1': (A, 10_000)}, [])

        self.assertTrue(settle.clean(found))


class ProcessingTest(unittest.TestCase):

    def sample(self, t, receipts, ledger):
        return {'t': t, 'receipts': receipts, 'ledger': ledger}

    def test_all_received(self):
        self.assertTrue(settle.all_received(5, 5))
        self.assertFalse(settle.all_received(4, 5))
        self.assertFalse(settle.all_received(6, 5))
        self.assertFalse(settle.all_received(0, 0))

    def test_ledger_above_truth_is_not_settled(self):
        self.assertIsNone(settle.settled_at([self.sample(1, 10, 9)], 8, 10))

    def test_waits_for_the_last_duplicate_event(self):
        # 원장은 이미 정답과 같지만 마지막 중복 이벤트가 아직 도착하지 않았다
        samples = [self.sample(1, 9, 8), self.sample(2, 10, 8), self.sample(3, 10, 8)]

        self.assertEqual(settle.settled_at(samples, 8, 10), 2)

    def test_samples_without_counts_are_skipped(self):
        samples = [self.sample(1, None, None), self.sample(2, 10, 8)]

        self.assertEqual(settle.settled_at(samples, 8, 10), 2)

    def test_drain_rate_excludes_the_wait_before_the_first_increase(self):
        samples = [(0.0, 0), (5.0, 0), (5.2, 100), (6.2, 600), (7.2, 1_100), (8.0, 1_100)]

        self.assertAlmostEqual(settle.drain_rate(samples, 1_100), 500.0)

    def test_unfinished_or_single_sample_drain_has_no_rate(self):
        self.assertIsNone(settle.drain_rate([(0, 0), (1, 100), (2, 900)], 1_000))
        self.assertIsNone(settle.drain_rate([(0, 0), (1, 1_000)], 1_000))
        self.assertIsNone(settle.drain_rate([(0, 0)], 1_000))
        self.assertIsNone(settle.drain_rate([], 1_000))


CHECK = {key: {'count': 0, 'first': []} for key in LISTS} | {'difference_milli_krw': 0}


def record(condition, repeat, **values):
    status = {} if condition.startswith('drain-') else {'finalize_status': 200}
    return {'condition': condition, 'repeat': repeat, 'valid': True, 'passed': True, 'all_received': True,
            'check': CHECK, **status, **values}


def closes(condition, *seconds):
    return [record(condition, i + 1, seconds=value) for i, value in enumerate(seconds)]


def drains(before, after):
    return ([record('drain-before', i + 1, rate=value) for i, value in enumerate(before)]
            + [record('drain-after', i + 1, rate=value) for i, value in enumerate(after)])


def overlaps(**changed):
    good = {'audit_passed': True, 'load_ok': True, 'seconds_after_last_response': 1.0, 'today_in_statement': 0,
            'finalize_status': 200}
    return [record('overlap-1m', 1, **good), record('overlap-1m', 2, **good),
            record('overlap-1m', 3, **{**good, **changed})]


def passed(results, name):
    return settle.verdict(results)[name]['passed']


class VerdictTest(unittest.TestCase):

    def test_close_1m_median_boundary(self):
        self.assertTrue(passed(closes('close-1m', 1.0, 30.0, 40.0), 'close-1m'))
        self.assertFalse(passed(closes('close-1m', 1.0, 30.001, 40.0), 'close-1m'))

    def test_drain_decrease_boundary(self):
        self.assertTrue(passed(drains([1000, 1000, 1000], [950, 950, 950]), 'drain'))
        self.assertFalse(passed(drains([1000, 1000, 1000], [949.9, 949.9, 949.9]), 'drain'))
        self.assertTrue(passed(drains([1000, 1000, 1000], [1100, 1100, 1100]), 'drain'))

    def test_drain_needs_three_rounds_of_both(self):
        self.assertFalse(passed(drains([1000, 1000, 1000], [1000, 1000]), 'drain'))
        self.assertFalse(passed(drains([1000, 1000, 1000], [1000, 1000, None]), 'drain'))

    def test_kill_needs_three_clean_samples(self):
        self.assertTrue(passed(closes('kill-1m', 1, 1, 1), 'kill-1m'))
        self.assertFalse(passed(closes('kill-1m', 1, 1), 'kill-1m'))
        invalid = closes('kill-1m', 1, 1, 1)
        invalid[2]['valid'] = False
        self.assertFalse(passed(invalid, 'kill-1m'))
        broken = closes('kill-1m', 1, 1, 1)
        broken[1]['check'] = {**CHECK, 'difference_milli_krw': 1}
        self.assertFalse(passed(broken, 'kill-1m'))

    def test_overlap_rules(self):
        self.assertTrue(passed(overlaps(), 'overlap-1m'))
        self.assertTrue(passed(overlaps(seconds_after_last_response=5.0), 'overlap-1m'))
        for changed in ({'load_ok': False}, {'audit_passed': False}, {'seconds_after_last_response': 5.001},
                        {'seconds_after_last_response': None}, {'today_in_statement': 1}, {'finalize_status': 409},
                        {'all_received': False}):
            self.assertFalse(passed(overlaps(**changed), 'overlap-1m'), changed)

    def test_missing_receipts_fail_every_condition(self):
        for name in ('close-100k', 'close-1m', 'kill-1m', 'history-1m'):
            results = closes(name, 1, 1, 1)
            results[0]['all_received'] = False
            self.assertFalse(passed(results, name), name)

    def test_a_failed_round_or_response_fails_every_condition(self):
        for name in ('close-100k', 'close-1m', 'kill-1m', 'history-1m'):
            for changed in ({'passed': False}, {'finalize_status': 409}, {'finalize_status': 0}):
                results = closes(name, 1, 1, 1)
                results[2].update(changed)
                self.assertFalse(passed(results, name), (name, changed))
        results = drains([1000, 1000, 1000], [1000, 1000, 1000])
        results[0]['passed'] = False
        self.assertFalse(passed(results, 'drain'))

    def test_conditions_without_a_limit(self):
        self.assertIsNone(passed(closes('history-1m', 100, 100, 100), 'history-1m'))
        self.assertIsNone(passed(closes('close-100k', 100, 100, 100), 'close-100k'))

    def test_only_present_conditions_are_judged(self):
        self.assertEqual(list(settle.verdict(closes('close-1m', 1, 1, 1))), ['close-1m'])


class DataTest(unittest.TestCase):

    def test_generated_rows_follow_the_app_formats(self):
        rows = list(settle.generate('a', datetime.date(2026, 12, 29), 1_300, 7))

        self.assertEqual(len(rows), 1_300)
        self.assertEqual(rows, list(settle.generate('a', datetime.date(2026, 12, 29), 1_300, 7)))
        impression, cpm, decision, ad, message = rows[601]
        self.assertIn(cpm, settle.run.CPMS)
        self.assertEqual(len(decision.split('\t')), 12)
        self.assertEqual(len(ad.split('\t')), 11)
        key, value = message.split('\t')
        self.assertEqual(key, impression)
        body = json.loads(value)
        self.assertEqual(list(body), ['schemaVersion', 'publisherId', 'eventId', 'impressionId', 'type',
                                      'occurredAt', 'receivedAt'])
        self.assertEqual((body['impressionId'], body['type']), (impression, 'IMPRESSION'))
        self.assertEqual(len({row[0] for row in rows}), 1_300)

    def test_events_fall_on_the_business_date_in_seoul_within_the_play_window(self):
        day = datetime.date(2026, 12, 29)
        for *_, decision, _, message in settle.generate('a', day, 1_300, 7):
            body = json.loads(message.split('\t')[1])
            occurred = datetime.datetime.fromisoformat(body['occurredAt'].replace('Z', '+00:00'))
            decided, play_until = (datetime.datetime.fromisoformat(value) for value in decision.split('\t')[6:8])
            self.assertEqual(occurred.astimezone(settle.KST).date(), day)
            self.assertTrue(decided <= occurred <= play_until)

    def test_chunks(self):
        self.assertEqual(list(settle.chunked(iter(range(5)), 2)), [[0, 1], [2, 3], [4]])

    def test_business_dates(self):
        now = datetime.datetime(2026, 12, 31, 15, 0, tzinfo=datetime.timezone.utc)

        self.assertEqual(settle.business_dates(now),
                         (datetime.date(2026, 12, 29), datetime.date(2026, 12, 30), datetime.date(2027, 1, 1)))

    def test_truth_is_accepted_or_stored_impressions(self):
        requests = [('a', 'e1', 202), ('b', 'e2', 503), ('c', 'e3', 0)]

        self.assertEqual(settle.truth_of(requests, {'e1', 'e2'}), {'a', 'b'})


def write(path, result):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result))


def stored(condition, repeat, **values):
    return record(condition, repeat, common='x', fingerprint='x', started_at=repeat, **values)


class ReplacedTest(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = pathlib.Path(directory.name) / 'm5'
        self.output.mkdir()

    def names(self, directory):
        return sorted(path.name for path in directory.glob('*.json'))

    def replaced(self):
        return [json.loads(path.read_text()) for path in sorted((self.output / 'replaced').glob('*.json'))]

    def test_moving_aside_never_overwrites(self):
        for value in (1, 2):
            write(self.output / 'close-1m-r1.json', stored('close-1m', 1, seconds=value))
            settle.set_aside(self.output, self.output / 'close-1m-r1.json')
        settle.set_aside(self.output, self.output / 'close-1m-r1.json')

        self.assertEqual(self.names(self.output), [])
        self.assertEqual(sorted(result['seconds'] for result in self.replaced()), [1, 2])

    def test_a_fresh_run_moves_every_repeat_of_its_own_conditions_only(self):
        for name in ('close-1m-r1', 'close-1m-r3', 'overlap-1m-r2', 'drain-before-r2'):
            write(self.output / f'{name}.json', {})

        settle.start_fresh(self.output, 'close', resume=True)
        self.assertEqual(len(self.names(self.output)), 4)
        settle.start_fresh(self.output, 'close', resume=False)

        self.assertEqual(self.names(self.output), ['drain-before-r2.json'])
        self.assertEqual(len(self.replaced()), 3)

    def test_a_fresh_drain_moves_both_sides(self):
        for name in ('close-1m-r1', 'drain-before-r1', 'drain-after-r3'):
            write(self.output / f'{name}.json', {})

        settle.start_fresh(self.output, 'drain', resume=False)

        self.assertEqual(self.names(self.output), ['close-1m-r1.json'])

    def test_an_earlier_valid_failure_keeps_the_condition_failed(self):
        for name in ('close-1m', 'history-1m', 'overlap-1m'):
            results = overlaps() if name == 'overlap-1m' else closes(name, 1, 1, 1)
            failure = record(name, 1, passed=False)

            found = settle.verdict(results, [failure, record(name, 2, passed=False)])[name]

            self.assertFalse(found['passed'], name)
            self.assertIn('앞선 실행의 유효한 실패 2회', found['reasons'])
            harmless = [record(name, 1), record(name, 2, passed=False, valid=False)]
            self.assertEqual(settle.verdict(results, harmless), settle.verdict(results), name)
        self.assertFalse(settle.verdict([], [record('drain-after', 1, passed=False)])['drain']['passed'])

    def test_summary_reads_replaced_failures_of_the_same_build_but_not_their_values(self):
        for repeat in (1, 2, 3):
            write(self.output / f'close-1m-r{repeat}.json', stored('close-1m', repeat, seconds=2.0))
        write(self.output / 'replaced' / 'close-1m-r1-1.json', stored('close-1m', 1, seconds=99.0, passed=False))
        write(self.output / 'replaced' / 'close-1m-r2-1.json',
              {**stored('close-1m', 2, passed=False), 'common': 'old', 'fingerprint': 'old'})
        session = types.SimpleNamespace(output=self.output, smoke=False)

        with contextlib.redirect_stdout(io.StringIO()):
            judged = settle.summarize(session, 'x', None)

        self.assertFalse(judged['close-1m']['passed'])
        self.assertIn('앞선 실행의 유효한 실패 1회', judged['close-1m']['reasons'])
        self.assertEqual(judged['close-1m']['value'], 2.0)
        summary = json.loads((self.output.parent / 'm5-summary.json').read_text())
        self.assertEqual(summary['conditions']['close-1m']['values']['seconds']['max'], 2.0)

    def test_running_a_round_again_keeps_the_previous_file(self):
        write(self.output / 'close-1m-r1.json', {'seconds': 1})
        session = types.SimpleNamespace(output=self.output, smoke=True, app_sha='a', before_sha=None, tool_sha='t',
                                        processes=types.SimpleNamespace(running=[]))
        current = types.SimpleNamespace(directory=self.output, stage='')

        with mock.patch.object(settle.run, 'other_containers', return_value=[]), \
                mock.patch.object(settle.run, 'busy_java', return_value=[]), \
                mock.patch.object(settle.run, 'describe', return_value={}), \
                contextlib.redirect_stdout(io.StringIO()):
            settle.save_round(session, 'x', 'x', 'close-1m', 1, current,
                              lambda: {'valid': True, 'passed': True})

        self.assertEqual(self.replaced(), [{'seconds': 1}])


class RoundsTest(unittest.TestCase):

    def test_rounds_are_fixed(self):
        self.assertEqual((settle.rounds_of(False), settle.rounds_of(True)), (settle.REQUIRED_ROUNDS, 1))
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            settle.parser().parse_args(['close', '--reps', '2'])

    def test_rounds_out_of_range_of_the_same_build_do_not_start(self):
        with tempfile.TemporaryDirectory() as directory:
            output = pathlib.Path(directory)
            write(output / 'close-1m-r3.json', stored('close-1m', 3))
            write(output / 'close-1m-r4.json', {**stored('close-1m', 4), 'common': 'old'})
            write(output / 'replaced' / 'close-1m-r5-1.json', stored('close-1m', 5))

            settle.require_rounds_in_range(output, 'x', 3)
            write(output / 'drain-after-r4.json', stored('drain-after', 4))
            with self.assertRaisesRegex(SystemExit, 'drain-after-r4.json'):
                settle.require_rounds_in_range(output, 'x', 3)


class CutoffTest(unittest.TestCase):

    def test_rows_per_partition_and_offsets_match_the_topic_end(self):
        good = {A: (settle.run.PARTITIONS, 100)}

        self.assertEqual(settle.cutoff_problems(good, {A: (100, 100)}), [])
        self.assertEqual(settle.cutoff_problems(good, {A: (90, 110)}), [])
        for cutoffs, ends in (({}, {A: (100, 100)}), ({A: (5, 100)}, {A: (100, 100)}),
                              (good, {A: (101, 110)}), (good, {A: (90, 99)}), (good, {}),
                              ({**good, B: (1, 1)}, {A: (100, 100)})):
            self.assertTrue(settle.cutoff_problems(cutoffs, ends), (cutoffs, ends))

    def test_check_ledger_reports_cutoffs_as_wrong_totals(self):
        def query(sql, path):
            return iter([['1', A]] if 'billing_statement_entry' in sql else [['1', 'i1', 'CHARGE', '10000', A]])

        with mock.patch.object(settle, 'query_file', query), \
                mock.patch.object(settle, 'statement_rows', return_value={A: statement((1, 10_000))}), \
                mock.patch.object(settle, 'cutoff_rows', return_value={}):
            found = settle.check_ledger(pathlib.Path('.'), {'i1': (A, 10_000)}, {A: (1, 1)})

        self.assertEqual(found['wrong_totals']['first'], [f'{A}:cutoff'])


class OverlapTimingTest(unittest.TestCase):

    def test_finalize_sent_about_five_seconds_into_the_load_overlaps(self):
        for offset in (4.0, 5.0, 6.0):
            self.assertEqual(settle.timing_problems(100 + offset, 100, 130), [], offset)

    def test_finalize_outside_the_window_or_after_the_load_does_not(self):
        for sent, start, end in ((103.9, 100, 130), (106.1, 100, 130), (105, 100, 104.9), (None, 100, 130),
                                 (105, None, None)):
            self.assertTrue(settle.timing_problems(sent, start, end), (sent, start, end))


class AfterKillTest(unittest.TestCase):

    def test_only_a_complete_commit_is_discarded(self):
        empty = {table: 0 for table, _ in settle.STATEMENT_TABLES}
        committed = {**empty, 'billing_statement': 1, 'billing_statement_entry': 10, 'billing_statement_cutoff': 6}

        self.assertEqual(settle.after_kill(empty, False), 'sample')
        self.assertEqual(settle.after_kill(committed, True), 'committed')
        self.assertEqual(settle.after_kill(committed, False), 'partial')
        for table in ('billing_statement_entry', 'billing_statement_cutoff', 'billing_statement_issue'):
            self.assertEqual(settle.after_kill({**empty, table: 1}, True), 'partial', table)

    def test_partial_rows_are_a_valid_failure_with_row_counts(self):
        counts = {'billing_statement_entry': 3, 'billing_statement': 0}
        infra = mock.Mock(token='t')
        infra.worker.send_signal = mock.Mock()
        infra.worker.returncode = -9
        watcher = mock.Mock()
        watcher.wait.return_value = 7
        with mock.patch.object(settle, 'AssignWatcher', return_value=watcher), \
                mock.patch.object(settle, 'reset_statement'), mock.patch.object(settle, 'finalize'), \
                mock.patch.object(settle, 'wait_released', return_value=(0.1, 0.1)), \
                mock.patch.object(settle, 'statement_table_rows', return_value=counts), \
                mock.patch.object(settle, 'check_ledger', return_value=CHECK):
            found = settle.kill_round(infra, A)

        self.assertEqual((found['valid'], found['passed'], found['discarded']), (True, False, 0))
        self.assertEqual(found['statement_table_rows'], counts)


class WatcherTest(unittest.TestCase):

    def test_ready_notice_carries_the_backend_pid(self):
        self.assertIn('pg_backend_pid()', settle.ASSIGN_WATCH.split("'READY %'")[1].split(';')[0])
        self.assertEqual(settle.notice_pid('NOTICE:  READY 41\n', 'READY'), 41)
        self.assertIsNone(settle.notice_pid('NOTICE:  FOUND <NULL>\n', 'FOUND'))

    def test_cancels_only_its_own_backend(self):
        watcher = settle.AssignWatcher.__new__(settle.AssignWatcher)
        watcher.process, watcher.processes, watcher.backend = mock.Mock(), mock.Mock(), 41
        watcher.process.poll.return_value = None
        with mock.patch.object(settle.run, 'psql') as psql:
            watcher.close()

        self.assertEqual(psql.call_args.args[0], 'SELECT pg_cancel_backend(41);')

    def test_released_locks_are_counted_for_the_watched_backend_only(self):
        with mock.patch.object(settle.run, 'rows', return_value=[['0', '0']]) as rows:
            settle.wait_released(7, 0.0 + settle.time.monotonic())

        sql = rows.call_args.args[0]
        self.assertIn("'billing_statement'::regclass AND pid = 7", sql)


class BeforeJarTest(unittest.TestCase):

    def stage(self, source, app):
        with tempfile.TemporaryDirectory() as directory:
            output = pathlib.Path(directory)
            (output / 'app.jar').write_bytes(source)
            path, sha = settle.stage_before_jar(output / 'app.jar', output, settle.run.hashlib.sha256(app).hexdigest())
            # prepare()가 app.jar를 덮어써도 복사본은 남는다
            (output / 'app.jar').write_bytes(app)
            self.assertEqual(path.read_bytes(), source)
            self.assertEqual(sha, settle.run.sha256(path))

    def test_copies_before_the_source_is_overwritten(self):
        self.stage(b'before', b'after')

    def test_same_build_does_not_start(self):
        with self.assertRaises(SystemExit):
            self.stage(b'same', b'same')


class WarmupTest(unittest.TestCase):

    def test_processed_warmup_has_no_problem(self):
        self.assertEqual(settle.warmup_problems(True, {'passed': True}, [], 10, 10, 20, 20), [])

    def test_unprocessed_warmup_invalidates_the_infrastructure(self):
        for changed in ((False, {'passed': True}, [], 10, 10, 20, 20), (True, {'passed': False}, [], 10, 10, 20, 20),
                        (True, {'passed': True}, ['warm: k6 종료 코드가 1입니다'], 10, 10, 20, 20),
                        (True, {'passed': True}, [], 9, 10, 20, 20), (True, {'passed': True}, [], 10, 10, 19, 20)):
            self.assertTrue(settle.warmup_problems(*changed), changed)

    def test_warmup_uses_the_main_rate_and_is_shorter_in_smoke(self):
        self.assertEqual(settle.sizes(False)['warm_seconds'], 30)
        self.assertLess(settle.sizes(True)['warm_seconds'], 30)


class PlanTest(unittest.TestCase):

    def test_drain_order_alternates(self):
        self.assertEqual(settle.drain_order(1), ['drain-before', 'drain-after'])
        self.assertEqual(settle.drain_order(2), ['drain-after', 'drain-before'])

    def test_close_groups_keep_ledgers_apart(self):
        self.assertEqual([names for _, names in settle.CLOSE_GROUPS],
                         [('close-100k',), ('close-1m', 'kill-1m', 'history-1m'), ('overlap-1m',)])

    def test_summary_keeps_only_the_same_build(self):
        results = [record('close-1m', 1, common='x', fingerprint='x', started_at=1),
                   record('close-1m', 2, common='old', fingerprint='old', started_at=2),
                   record('drain-after', 1, common='x', fingerprint='x+b1', started_at=3),
                   record('drain-after', 2, common='x', fingerprint='x+b2', started_at=4)]

        chosen = settle.select_rounds(results, 'x', None)
        self.assertEqual([(r['condition'], r['repeat']) for r in chosen], [('close-1m', 1), ('drain-after', 2)])
        chosen = settle.select_rounds(results, 'x', 'x+b1')
        self.assertEqual([(r['condition'], r['repeat']) for r in chosen], [('close-1m', 1), ('drain-after', 1)])

    def test_one_pending_overlap_round_reruns_all_of_them(self):
        planned = settle.planned('close', 3)

        pending = settle.whole_overlap([('close-1m', 2), ('overlap-1m', 3)], planned)

        self.assertEqual(pending, [('close-1m', 2), ('overlap-1m', 1), ('overlap-1m', 2), ('overlap-1m', 3)])
        self.assertEqual(settle.whole_overlap([('close-1m', 2)], planned), [('close-1m', 2)])


if __name__ == '__main__':
    unittest.main()
