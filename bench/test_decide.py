"""decide.py의 판정, rtt.py의 왕복 기록 테스트. Docker 없이 돈다."""
import collections
import contextlib
import datetime
import io
import json
import pathlib
import socket
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

import decide
import measure
import rtt
import run
import settle


def request(number=0, start=0, duration=10.0, status=200, outcome='FILLED', reason='none', direct=1):
    return (start, duration, status, outcome, reason, number, direct)


def many(count, first=0, **values):
    return [request(number=first + i, **values) for i in range(count)]


def stats(requests):
    return measure.decision_stats([found[:5] for found in requests])


def result(**values):
    found = {'dropped': {'warm': 0, 'main': 0}, 'generator_limit': [], 'generator_limit_warm': [],
             'first_block': {'upper_ms_exact': 300.0}, 'dsp_attempts': {'sent': 100}}
    found.update(values)
    return found


class WindowTest(unittest.TestCase):

    def test_windows_are_widened_by_the_guards(self):
        self.assertEqual(decide.excluded_windows([[1000, 1100]]), [(800, 2600)])

    def test_overlapping_windows_are_merged(self):
        # 둘째의 넓힌 시작(2600)이 첫째의 넓힌 끝(2600)과 같아도 합친다
        self.assertEqual(decide.excluded_windows([[2800, 2900], [1000, 1100]]), [(800, 4400)])
        self.assertEqual(decide.excluded_windows([[2801, 2900], [1000, 1100]]), [(800, 2600), (2601, 4400)])

    def test_request_starting_exactly_on_a_boundary_is_excluded(self):
        requests = [request(i, start) for i, start in enumerate((799, 800, 2600, 2601))]

        self.assertEqual([found[0] for found in decide.outside(requests, [(800, 2600)])], [799, 2601])


class NormalVerdictTest(unittest.TestCase):

    def test_filled_ratio_of_exactly_99_percent_passes(self):
        requests = many(99) + [request(99, outcome='PARTIAL', reason='DSP_TIMEOUT')]
        self.assertEqual(decide.normal_problems(stats(requests)), [])

        worse = many(98) + many(2, 98, outcome='PARTIAL', reason='DSP_TIMEOUT')
        self.assertEqual(len(decide.normal_problems(stats(worse))), 1)

    def test_non_200_ratio_of_exactly_one_per_thousand_passes(self):
        self.assertEqual(decide.normal_problems(stats(many(999) + [request(999, status=503, outcome='-')])), [])
        worse = many(998) + many(2, 998, status=503, outcome='-')

        self.assertEqual(len(decide.normal_problems(stats(worse))), 1)

    def test_connection_errors_are_not_200(self):
        worse = many(998) + many(2, 998, status=0, outcome='-')

        self.assertIn('200이 아닌 응답', decide.normal_problems(stats(worse))[0])

    def test_p95_of_exactly_100_and_p99_of_exactly_200_pass(self):
        requests = many(94) + many(5, 94, duration=100.0) + [request(99, duration=200.0)]
        self.assertEqual(decide.normal_problems(stats(requests)), [])

        self.assertIn('p95', decide.normal_problems(stats(many(94) + many(6, 94, duration=100.1)))[0])
        self.assertIn('p99', decide.normal_problems(stats(many(98) + many(2, 98, duration=200.1)))[-1])

    def test_no_requests_is_not_a_pass(self):
        self.assertTrue(decide.normal_problems(stats([])))
        self.assertTrue(decide.fault_problems(stats([]), []))


class FaultVerdictTest(unittest.TestCase):

    def test_partial_with_only_a_dsp_ad_fails(self):
        requests = many(9, outcome='PARTIAL', reason='DSP_ERROR') + [
            request(9, outcome='PARTIAL', reason='NO_ELIGIBLE_AD', direct=0)]

        self.assertEqual(len(decide.fault_problems(stats(requests), requests)), 1)
        self.assertEqual(decide.fault_problems(stats(requests[:9]), requests[:9]), [])

    def test_503_is_counted_once_as_not_200(self):
        requests = many(999) + [request(999, status=503, outcome='-', direct=0)]

        self.assertEqual(decide.fault_problems(stats(requests), requests), [])


class WholeOnlyTest(unittest.TestCase):

    def test_upper_bound_of_exactly_1000_passes(self):
        self.assertEqual(decide.whole_only_problems(result(first_block={'upper_ms_exact': 1000.0}), True), [])
        self.assertTrue(decide.whole_only_problems(result(first_block={'upper_ms_exact': 1000.4}), True))
        self.assertTrue(decide.whole_only_problems(result(first_block=None), True))

    def test_dsp_call_limit(self):
        self.assertEqual(decide.whole_only_problems(result(dsp_attempts={'sent': 500}), True), [])
        self.assertTrue(decide.whole_only_problems(result(dsp_attempts={'sent': 501}), True))
        self.assertEqual(decide.whole_only_problems(result(dsp_attempts={'sent': 0}), True), [])
        self.assertTrue(decide.whole_only_problems(result(dsp_attempts={'sent': None}), True))
        self.assertTrue(decide.whole_only_problems(result(dsp_attempts=None), True))

    def test_circuit_and_calls_are_not_judged_without_a_fault(self):
        self.assertEqual(decide.whole_only_problems(result(first_block=None, dsp_attempts=None), False), [])

    def test_generator_limit_fails_even_without_drops(self):
        for key in ('generator_limit', 'generator_limit_warm'):
            self.assertTrue(decide.whole_only_problems(result(**{key: ['적게 보냄']}), False), key)
        self.assertTrue(decide.whole_only_problems(result(dropped={'warm': 0, 'main': 1}), False))

    def test_dead_serving_fails(self):
        self.assertTrue(decide.whole_only_problems(result(failure='serving 프로세스가 부하 중에 죽었습니다'), False))

    def test_warm_shortfall_is_a_valid_failure(self):
        measured = result(generator_limit_warm=['step-250: 적게 보냄'], excluded_ratio=0.0, main_start_ms=0)

        self.assertEqual(decide.round_invalid(measured, [], False), [])
        self.assertTrue(decide.whole_only_problems(measured, False))


class InvalidTest(unittest.TestCase):

    def test_excluded_ratio_of_exactly_a_quarter_is_valid(self):
        self.assertEqual(decide.round_invalid({'excluded_ratio': 0.25}, [], False), [])
        self.assertTrue(decide.round_invalid({'excluded_ratio': 0.2501}, [], False))

    def test_missing_round_trip_record_and_dead_mock(self):
        self.assertTrue(decide.round_invalid({}, None, False))
        self.assertTrue(decide.round_invalid({'mock_problems': ['모의 DSP에 OutOfMemoryError']}, [], False))

    def test_stall_in_the_first_second_invalidates_a_fault_round_only(self):
        measured = {'main_start_ms': 10_000}
        late, early = [[11_100, 11_300]], [[10_900, 11_060]]

        self.assertEqual(decide.round_invalid(measured, late, True), [])
        self.assertTrue(decide.round_invalid(measured, early, True))
        self.assertEqual(decide.round_invalid(measured, early, False), [])

    def test_guard_windows_are_not_used_for_the_first_second(self):
        # 넓힌 구간(9,800~)은 첫 1초에 걸리지만 멈춤 자체는 본 부하 전에 끝났다
        self.assertEqual(decide.round_invalid({'main_start_ms': 10_000}, [[9_000, 9_999]], True), [])

    def test_existing_decisions_of_a_run_invalidate(self):
        self.assertEqual(decide.round_invalid({'existing_decisions': {'step-250': 0, 'main': 0}}, [], False), [])
        self.assertTrue(decide.round_invalid({'existing_decisions': {'step-250': 3}}, [], False))

    def test_duplicated_or_missing_numbers_invalidate(self):
        self.assertEqual(decide.number_problems('main', many(3), 3), [])
        duplicated = decide.number_problems('main', [request(1), request(1), request(2)], 3)
        self.assertTrue(duplicated)
        self.assertTrue(decide.number_problems('main', many(2), 3))
        self.assertTrue(decide.round_invalid({'number_problems': duplicated}, [], False))

    def test_log_lines_carry_number_and_direct_flag(self):
        text = 'time="x" level=info msg="DEC 1000 12.5 200 PARTIAL DSP_TIMEOUT 7 1" source=console\n'

        self.assertEqual(decide.parse_requests(text), [(1000, 12.5, 200, 'PARTIAL', 'DSP_TIMEOUT', 7, 1)])
        self.assertEqual(measure.parse_decisions(text), [(1000, 12.5, 200, 'PARTIAL', 'DSP_TIMEOUT')])


class JudgeTest(unittest.TestCase):

    def test_whole_and_excluding_stalls_are_judged_separately(self):
        requests = many(100, start=10_000) + many(10, 100, start=1_000, status=503, outcome='-')

        found = decide.judge(result(), requests, [[1_000, 1_100]], False)

        self.assertFalse(found['whole']['passed'])
        self.assertTrue(found['excluding_stalls']['passed'])
        self.assertEqual(found['excluding_stalls']['stats']['requests'], 100)

    def test_whole_only_criteria_apply_to_both(self):
        found = decide.judge(result(generator_limit=['적게 보냄']), many(10), [], False)

        self.assertEqual([found[key]['passed'] for key in decide.VIEWS], [False, False])


def round_of(repeat, whole=True, excluding=True, valid=True, side='after'):
    return {'condition': 'normal-1000', 'side': side, 'repeat': repeat, 'valid': valid, 'fingerprint': 'f',
            'verdict': {'whole': {'passed': whole, 'problems': [], 'stats': stats(many(2))},
                        'excluding_stalls': {'passed': excluding, 'problems': [], 'stats': stats(many(2))}}}


class SummaryTest(unittest.TestCase):

    def entry(self, rounds, earlier=(), smoke=False, side='after'):
        return decide.summarize(rounds, list(earlier), smoke)['normal-1000'][side]

    def test_after_needs_all_three_rounds(self):
        three = [round_of(1), round_of(2), round_of(3)]
        self.assertEqual(self.entry(three)['verdict'], {'whole': True, 'excluding_stalls': True})
        self.assertEqual(self.entry(three[:2])['verdict'], {'whole': None, 'excluding_stalls': None})
        self.assertEqual(self.entry([round_of(1), round_of(2), round_of(3, whole=False)])['verdict'],
                         {'whole': False, 'excluding_stalls': True})

    def test_earlier_valid_failure_keeps_it_failed(self):
        three = [round_of(1), round_of(2), round_of(3)]

        self.assertFalse(self.entry(three, [round_of(1, whole=False)])['verdict']['whole'])
        self.assertTrue(self.entry(three, [round_of(1, whole=False, valid=False)])['verdict']['whole'])

    def test_before_and_smoke_are_not_judged(self):
        self.assertIsNone(self.entry([round_of(1, side='before')], side='before')['verdict'])
        self.assertIsNone(self.entry([round_of(1)], smoke=True)['verdict'])

    def test_invalid_rounds_are_listed_but_their_values_are_not_used(self):
        invalid = dict(round_of(1, valid=False), invalid_reasons=['왕복 기록이 없습니다'])

        entry = self.entry([round_of(2)], [invalid])

        self.assertEqual(entry['valid_rounds'], 1)
        self.assertEqual(entry['whole']['p95 ms']['n'], 1)
        self.assertEqual(entry['invalid_reasons'], ['1회: 왕복 기록이 없습니다'])


class ArgumentsTest(unittest.TestCase):

    def test_each_jar_gets_max_concurrent_exactly_once(self):
        with tempfile.TemporaryDirectory() as directory:
            output = pathlib.Path(directory)
            session = run.Session(output, 1, True)
            session.environment, commands = {}, []
            session.processes = types.SimpleNamespace(start=lambda command, log, env: commands.append(command))
            for side, expected in (('before', '40'), ('after', '80')):
                decide.use_side(session, side, output / f'{side}.jar', side)
                with mock.patch.object(run, 'java_home', return_value='/jdk'), \
                        mock.patch.object(run, 'output_of', return_value='1'), \
                        mock.patch.object(run, 'on_ac_power', return_value=True):
                    run.Run(session, output / side).app('serving', wait=False)
                    recorded = run.describe(session)
                for arguments in (commands[-1], recorded['app_arguments']):
                    self.assertEqual([found for found in arguments if 'max-concurrent' in found],
                                     [f'--adlab.dsp.max-concurrent={expected}'], side)
                    self.assertEqual([found for found in arguments if 'min-budget' in found],
                                     ['--adlab.dsp.min-budget=50ms'] if side == 'after' else [], side)
                self.assertEqual(recorded['app_jar_sha256'], side)
        self.assertIn('--adlab.dsp.max-concurrent=40', run.APP_ARGUMENTS)


class ScheduleTest(unittest.TestCase):

    def test_odd_repeats_start_with_before_and_even_with_after(self):
        found = decide.planned(False)

        self.assertEqual(len(found), 24)
        self.assertEqual([(condition['id'], side, repeat) for condition, side, repeat in found[:2]],
                         [('normal-1000', 'before', 1), ('normal-1000', 'after', 1)])
        self.assertEqual([side for _, side, repeat in found if repeat == 2][:2], ['after', 'before'])
        self.assertEqual([side for _, side, repeat in found if repeat == 3][:2], ['before', 'after'])
        self.assertEqual(collections.Counter((c['id'], side) for c, side, _ in found)[('delay-500', 'after')], 3)

    def test_smoke_is_two_conditions_once(self):
        self.assertEqual([(condition['id'], side) for condition, side, _ in decide.planned(True)],
                         [('normal-1000', 'before'), ('normal-1000', 'after'),
                          ('delay-500', 'before'), ('delay-500', 'after')])

    def test_another_date_is_not_reused(self):
        parts = {'app': 'a', 'before': 'b'}
        first = decide.fingerprint_of(parts, '2027-01-02')

        self.assertTrue(measure.reusable({'valid': True, 'fingerprint': first},
                                         decide.fingerprint_of(parts, '2027-01-02')))
        self.assertFalse(measure.reusable({'valid': True, 'fingerprint': first},
                                          decide.fingerprint_of(parts, '2027-01-03')))


class AttemptTest(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = pathlib.Path(directory.name)
        self.item = (decide.CONDITIONS[0], 'after', 1)

    def attempts(self, outcomes, invalid):
        measured = iter(outcomes)

        def measure_once():
            valid = next(measured)
            path = decide.result_path(self.output, *self.item)
            path.write_text(json.dumps({'condition': 'normal-1000', 'side': 'after', 'repeat': 1, 'valid': valid,
                                        'fingerprint': 'f'}))
            return {'valid': valid}

        with contextlib.redirect_stdout(io.StringIO()):
            return decide.attempt(self.output, self.item, invalid, measure_once)

    def test_invalid_round_is_moved_aside_and_measured_again(self):
        invalid = collections.Counter()

        self.assertTrue(self.attempts([False, True], invalid)['valid'])
        self.assertEqual(len(list((self.output / 'replaced').glob('*.json'))), 1)

    def test_three_extra_attempts_per_condition_and_jar(self):
        invalid = collections.Counter()

        self.assertFalse(self.attempts([False] * 4, invalid)['valid'])
        self.assertFalse(decide.result_path(self.output, *self.item).exists())
        self.assertIsNone(self.attempts([], invalid))

    def test_invalid_history_of_the_same_build_counts(self):
        replaced = [{'condition': 'normal-1000', 'side': 'after', 'valid': False, 'fingerprint': 'f'},
                    {'condition': 'normal-1000', 'side': 'after', 'valid': False, 'fingerprint': 'f',
                     'interrupted': True},
                    {'condition': 'normal-1000', 'side': 'after', 'valid': False, 'fingerprint': 'old'}]

        self.assertEqual(decide.invalid_counts(replaced, 'f'), {('normal-1000', 'after'): 1})


class EchoServer:
    """받은 것을 돌려준다. delay_from번째 왕복부터는 delay초 뒤에 돌려준다."""

    def __init__(self, delays):
        self.delays = delays
        self.listener = socket.socket()
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen(1)
        self.port = self.listener.getsockname()[1]
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def serve(self):
        connection, _ = self.listener.accept()
        with connection:
            received, round_trip = b'', 0
            while data := connection.recv(4096):
                received += data
                if len(received) >= rtt.SIZE:
                    time.sleep(self.delays.get(round_trip, 0))
                    try:
                        connection.sendall(received)
                    except OSError:
                        return
                    received, round_trip = b'', round_trip + 1


class RoundTripTest(unittest.TestCase):

    def record(self, delays, stop_after):
        server = EchoServer(delays)
        self.addCleanup(server.listener.close)
        started = time.monotonic()
        with rtt.connect(server.port) as connection:
            return rtt.record(connection, lambda: time.monotonic() - started > stop_after)

    def test_slow_round_trip_is_a_stall(self):
        before = time.time() * 1000

        found = self.record({5: 0.12}, 0.4)

        self.assertEqual(len(found['stalls']), 1)
        start, end = found['stalls'][0]
        self.assertTrue(before <= start < end <= time.time() * 1000 + 1)
        self.assertGreater(end - start, 100)
        self.assertGreater(found['count'], 5)
        self.assertLessEqual(found['p50_ms'], found['p99_ms'])
        self.assertGreater(found['max_ms'], 100)

    def test_round_trip_in_progress_at_the_end_is_kept_if_slow(self):
        found = self.record({5: 2.0}, 0.3)

        self.assertEqual(len(found['stalls']), 1)
        self.assertGreater(found['stalls'][0][1] - found['stalls'][0][0], 50)


KST_NOON = datetime.datetime(2027, 1, 2, 12, 0, tzinfo=settle.KST)
NEXT_DAY = datetime.datetime(2027, 1, 3, 0, 1, tzinfo=settle.KST)
SHAS = {'before': 'b', 'after': 'a'}


class FakeProcesses:

    def __init__(self, events, exited=None):
        self.events = events
        self.running = [types.SimpleNamespace(args=['k6', 'run'], poll=lambda: None),
                        types.SimpleNamespace(args=['java', '--adlab.roles=serving'], poll=lambda: exited)]

    def stop_all(self):
        self.events.append('stop_all')
        self.running = []


class RoundCase(unittest.TestCase):

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = pathlib.Path(directory.name)
        self.events = []
        self.item = (decide.CONDITIONS[0], 'after', 1)

    def session(self, exited=None, smoke=False):
        return types.SimpleNamespace(output=self.output, smoke=smoke, tool_sha={}, date='2027-01-02',
                                     processes=FakeProcesses(self.events, exited))

    def round(self, stage='워밍업', error=RuntimeError('boom'), exited=None, psql=None, smoke=False,
              measured=None, clock=None, interference=(), mock_found=(), prepare=None):
        def measure_round(session, current, condition):
            current.stage = stage
            if prepare:
                prepare(current)
            if error:
                raise error
            return dict(measured)

        def answer(method, url, *args, **kwargs):
            return 200, ''

        def database(sql):
            self.events.append('check')
            if psql:
                raise psql
            return '1'

        with mock.patch.object(decide, 'measure_round', side_effect=measure_round), \
                mock.patch.object(decide, 'mock_problems', return_value=list(mock_found)), \
                mock.patch.object(decide, 'kst_now', side_effect=clock, return_value=KST_NOON), \
                mock.patch.object(run, 'http', side_effect=answer), \
                mock.patch.object(run, 'psql', side_effect=database), \
                mock.patch.object(run, 'other_containers', return_value=list(interference)), \
                mock.patch.object(settle, 'others_java', return_value=[]), \
                mock.patch.object(run, 'on_ac_power', return_value=True), \
                mock.patch.object(run, 'describe', return_value={}), \
                contextlib.redirect_stdout(io.StringIO()):
            return decide.run_round(self.session(exited, smoke), 'f', SHAS, self.item)

    def saved(self):
        return json.loads(decide.result_path(self.output, *self.item).read_text())


class AppFailureTest(RoundCase):

    def assert_valid_failure(self, found):
        self.assertEqual((found['valid'], found['passed'], found['invalid_reasons']), (True, False, []))
        for view in decide.VIEWS:
            self.assertFalse(found['verdict'][view]['passed'])
            self.assertTrue(found['verdict'][view]['problems'])
            self.assertEqual(found['verdict'][view]['stats']['requests'], 0)
        self.assertEqual(self.saved()['valid'], True)

    def test_app_exit_during_warm_up_is_a_valid_failure(self):
        self.assert_valid_failure(self.round('워밍업', exited=1))

    def test_app_exit_during_main_load_is_a_valid_failure(self):
        self.assert_valid_failure(self.round('본 부하', exited=137))

    def test_serving_failure_of_a_live_app_is_a_valid_failure_checked_before_stopping(self):
        # 잠깐 응답하지 않았다가 살아났거나 503만 주는 앱도 처음 예외의 출처로 판단한다
        self.assert_valid_failure(self.round('본 부하', error=run.ServingFailure('timed out')))

        self.assertLess(self.events.index('check'), self.events.index('stop_all'))

    def test_another_error_with_a_healthy_app_stays_invalid(self):
        found = self.round('본 부하')

        self.assertEqual((found['valid'], found.get('verdict')), (False, None))
        self.assertIn('본 부하 단계에서 실패', found['invalid_reasons'][0])

    def test_database_or_mock_trouble_stays_invalid(self):
        for exited, error in ((None, run.ServingFailure('x')), (1, RuntimeError('x'))):
            self.assertFalse(self.round('워밍업', error=error, exited=exited,
                                        psql=RuntimeError('docker 실패'))['valid'])
            self.assertFalse(self.round('워밍업', error=error, exited=exited,
                                        mock_found=['모의 DSP에 OutOfMemoryError가 있습니다'])['valid'])

    def test_errors_before_the_load_stay_invalid(self):
        for stage in ('인프라 기동', 'Mock 데우기', '앱 기동'):
            self.assertFalse(self.round(stage, error=run.ServingFailure('x'), exited=1)['valid'], stage)

    def test_interference_still_invalidates(self):
        found = self.round('워밍업', exited=1, interference=['other (image)'])

        self.assertFalse(found['valid'])

    def test_interrupts_are_kept_as_before(self):
        with self.assertRaises(KeyboardInterrupt):
            self.round('본 부하', error=KeyboardInterrupt(), exited=1)

        self.assertEqual((self.saved()['valid'], self.saved()['interrupted']), (False, True))

    def test_smoke_does_not_judge(self):
        self.assertIsNone(self.round('워밍업', exited=1, smoke=True)['passed'])

    def test_summary_with_such_a_round_fails_the_condition(self):
        failed = self.round('워밍업', exited=1)
        rounds = [failed, round_of(2), round_of(3)]

        entry = decide.summarize(rounds, [], False)['normal-1000']['after']

        self.assertEqual(entry['verdict'], {'whole': False, 'excluding_stalls': False})
        self.assertEqual(entry['whole']['p95 ms']['n'], 2)
        alone = decide.summarize([failed], [], False)
        self.assertEqual(alone['normal-1000']['after']['whole'], {})
        session = types.SimpleNamespace(output=self.output, smoke=False)
        with contextlib.redirect_stdout(io.StringIO()):
            decide.report(session, 'f')


def load_files(current, label, http_reqs, logged, summary=True):
    current.directory.mkdir(parents=True, exist_ok=True)
    (current.directory / f'{label}.console.log').write_text(
        ''.join(f'DEC 1000 5 200 FILLED none {number} 1\n' for number in logged))
    if summary:
        (current.directory / f'{label}.summary.json').write_text(
            json.dumps({'metrics': {'http_reqs': {'values': {'count': http_reqs}}}}))


class EarlierFindingsTest(RoundCase):

    def failed(self, prepare):
        return self.round('본 부하', error=run.ServingFailure('x'), prepare=prepare)

    def test_findings_of_finished_loads_still_invalidate(self):
        def prepare(current):
            current.load_reasons = ['warm: k6 종료 코드가 107입니다']
            current.existing_decisions = {'step-250': 3, 'warm': 0}

        found = self.failed(prepare)

        self.assertFalse(found['valid'])
        self.assertIn('warm: k6 종료 코드가 107입니다', found['invalid_reasons'])
        self.assertTrue(any('step-250' in reason for reason in found['invalid_reasons']))

    def test_numbers_are_checked_where_summary_and_log_exist(self):
        def duplicated(current):
            load_files(current, 'step-250', 2, [0, 0])

        def unfinished(current):
            load_files(current, 'warm', 2, [0, 1])
            load_files(current, 'main', 0, [0, 0], summary=False)
            # Mock을 데운 부하는 번호를 남기지 않는다
            load_files(current, 'mock-warm-1', 100, [])

        self.assertFalse(self.failed(duplicated)['valid'])
        self.assertTrue(self.failed(unfinished)['valid'])

    def test_recorded_stall_in_the_first_second_invalidates_faults_only(self):
        def stalled(at):
            def prepare(current):
                # 본 부하의 첫 요청은 1000ms에 시작했다
                load_files(current, 'main', 1, [0], summary=False)
                (current.directory / 'rtt.json').write_text(json.dumps({'count': 9, 'stalls': [[at, at + 150]]}))
            return prepare

        self.assertTrue(self.failed(stalled(1900))['valid'])
        self.item = (decide.CONDITIONS[1], 'after', 1)
        self.assertFalse(self.failed(stalled(1900))['valid'])
        self.assertTrue(self.failed(stalled(2100))['valid'])


class DateTest(RoundCase):

    def test_no_round_starts_on_another_date(self):
        with self.assertRaises(SystemExit) as stopped:
            self.round(error=None, measured={}, clock=[NEXT_DAY])

        self.assertIn('날짜가 바뀌어 멈췄습니다', str(stopped.exception))
        self.assertFalse(decide.result_path(self.output, *self.item).exists())

    def test_round_that_crossed_midnight_is_dropped_without_using_an_attempt(self):
        for error in (None, RuntimeError('boom')):
            measured = {'valid': True, 'passed': True, 'invalid_reasons': []}
            with self.assertRaises(SystemExit) as stopped:
                self.round(error=error, measured=measured, exited=1, clock=[KST_NOON, NEXT_DAY])

            self.assertIn('날짜가 바뀌어 멈췄습니다', str(stopped.exception))
            found = self.saved()
            self.assertEqual((found['valid'], found['passed'], found['interrupted']), (False, False, True))
            self.assertEqual(decide.invalid_counts([found], 'f'), {})

    def test_no_round_or_extra_attempt_starts_just_before_midnight(self):
        late = datetime.datetime(2027, 1, 2, 23, 58, tzinfo=settle.KST)

        with self.assertRaises(SystemExit):
            self.round(error=None, measured={}, clock=[late])

        self.assertFalse(decide.result_path(self.output, *self.item).exists())
        measured = {'valid': True, 'passed': None, 'invalid_reasons': []}
        self.assertTrue(self.round(error=None, measured=measured, smoke=True, clock=[late, late])['valid'])

    def test_does_not_start_too_close_to_midnight(self):
        late = datetime.datetime(2027, 1, 2, 23, 30, tzinfo=settle.KST)

        decide.require_time_before_midnight(late, 10, False)
        with self.assertRaises(SystemExit):
            decide.require_time_before_midnight(late, 11, False)
        decide.require_time_before_midnight(late, 11, True)
        decide.require_time_before_midnight(late, 0, False)


class NoRequestTest(RoundCase):

    def measured(self, http_reqs, k6_reasons=()):
        def experiment(current, condition, warm, seconds, steps=(), beside=None):
            (current.directory / 'warm.console.log').write_text('')
            (current.directory / 'main.console.log').write_text('')
            return {'steps': [], 'k6': {'warm': {'http_reqs': 0}, 'main': {'http_reqs': http_reqs}},
                    'invalid_reasons': list(k6_reasons), 'generator_limit': ['보낸 요청이 0건'],
                    'generator_limit_warm': [], 'dsp_attempts': None, 'first_block': None}

        current = types.SimpleNamespace(directory=self.output, stage='', dropped={})
        probe = types.SimpleNamespace(read=lambda: {'count': 1, 'stalls': []})
        with mock.patch.object(run, 'fresh_infrastructure'), \
                mock.patch.object(decide, 'warm_mock', return_value=[]), \
                mock.patch.object(decide, 'RttProbe', return_value=probe), \
                mock.patch.object(run, 'decision_experiment', side_effect=experiment), \
                mock.patch.object(decide, 'mock_problems', return_value=[]), \
                mock.patch.object(decide, 'committed_503', return_value=0), \
                mock.patch.object(run, 'other_containers', return_value=[]), \
                mock.patch.object(settle, 'others_java', return_value=[]), \
                mock.patch.object(run, 'on_ac_power', return_value=True):
            return decide.measure_round(self.session(), current, decide.CONDITIONS[0])

    def test_no_request_sent_is_a_valid_failure(self):
        found = self.measured(0)

        self.assertEqual((found['valid'], found['passed'], found['invalid_reasons']), (True, False, []))

    def test_requests_without_a_log_stay_invalid(self):
        found = self.measured(5)

        self.assertFalse(found['valid'])
        self.assertTrue(found['invalid_reasons'])

    def test_failed_k6_with_no_request_stays_invalid(self):
        self.assertFalse(self.measured(0, ['main: k6 종료 코드가 107입니다'])['valid'])


if __name__ == '__main__':
    unittest.main()
