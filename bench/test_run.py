"""measure.py의 판정과 집계 테스트. Docker 없이 돈다."""
import collections
import contextlib
import http.client
import pathlib
import random
import tempfile
import types
import unittest
from unittest import mock

import measure
import run


def decision(start, duration=10.0, status=200, outcome='FILLED', reason='none'):
    return (start, duration, status, outcome, reason)


class LoadIntegrityTest(unittest.TestCase):

    def test_matching_log_and_counters_are_fine(self):
        self.assertEqual(measure.load_integrity({202: 3, 503: 1}, {202: 3, 503: 1, 0: 0}, 0), [])

    def test_lost_log_lines_invalidate(self):
        reasons = measure.load_integrity({202: 2}, {202: 3}, 0)

        self.assertEqual(len(reasons), 1)
        self.assertIn('202', reasons[0])

    def test_k6_failure_invalidates(self):
        self.assertTrue(measure.load_integrity({202: 1}, {202: 1}, 107))


class DecisionStatsTest(unittest.TestCase):

    def test_parses_log_lines(self):
        text = ('time="x" level=info msg="DEC 1000 12.5 200 PARTIAL DSP_TIMEOUT" source=console\n'
                'time="x" level=info msg="DEC 1001 3 503 - none" source=console\n')

        self.assertEqual(measure.parse_decisions(text),
                         [(1000, 12.5, 200, 'PARTIAL', 'DSP_TIMEOUT'), (1001, 3.0, 503, '-', 'none')])

    def test_counts_ratios_and_percentiles(self):
        stats = measure.decision_stats([decision(0, 10), decision(1, 20, 503, '-'), decision(2, 30, 0, '-'),
                                        decision(3, 40, outcome='PARTIAL', reason='DSP_TIMEOUT')])

        self.assertEqual(stats['requests'], 4)
        self.assertEqual(stats['counts'], {'FILLED_none': 1, 'HTTP_503': 1, 'HTTP_0': 1, 'PARTIAL_DSP_TIMEOUT': 1})
        self.assertEqual(stats['ratio_503'], 0.25)
        self.assertEqual(stats['connection_errors'], 1)
        self.assertEqual(stats['duration_ms']['p50'], 20)
        self.assertEqual(stats['duration_ms']['p99'], 40)

    def test_splits_at_circuit_bounds_and_leaves_ambiguous_out(self):
        requests = [decision(1000 + offset) for offset in (0, 40, 99, 100, 150, 180, 500)]

        split = measure.split_decisions(requests, 100, 180)

        self.assertEqual(split['before']['requests'], 3)
        self.assertEqual(split['ambiguous_requests'], 2)
        self.assertEqual(split['after']['requests'], 2)

    def test_unexpected_responses_invalidate(self):
        for outcome, status in (('PARSE', 200), ('-', 400)):
            stats = measure.decision_stats([decision(0, status=status, outcome=outcome)])

            self.assertTrue(measure.invalid_decisions(stats), outcome)
        fine = measure.decision_stats([decision(0, status=0, outcome='-'), decision(1, status=503, outcome='-')])
        self.assertEqual(measure.invalid_decisions(fine), [])


class PlanTest(unittest.TestCase):

    def test_plan_has_exactly_the_requested_length_and_close_resends(self):
        order = measure.resend_order(30_000, 1000, random.Random(1))

        self.assertEqual(len(order), 30_000)
        counts = collections.Counter(kind for _, kind in order)
        self.assertEqual(counts['same'], counts['again'])
        self.assertAlmostEqual(counts['same'] / counts['first'], 0.05, delta=0.001)
        position = {}
        for at, (index, kind) in enumerate(order):
            if kind == 'first':
                position[index] = at
            else:
                # 원래 요청 뒤, 1.2초 안에 다시 보낸다
                self.assertTrue(0 < at - position[index] <= 1200, (index, kind, at - position[index]))


class SmallParsersTest(unittest.TestCase):

    def test_cpu_time(self):
        self.assertEqual(measure.parse_cpu_time('  0:12.50\n'), 12.5)
        self.assertEqual(measure.parse_cpu_time('1:02:03.00'), 3723)
        self.assertEqual(measure.parse_cpu_time('1-00:00:01.00'), 86401)

    def test_offsets(self):
        self.assertEqual(measure.parse_offsets('0:5:5 1:3:2 2:0:0'), ({0: 5, 1: 3, 2: 0}, {0: 5, 1: 2, 2: 0}))
        with self.assertRaises(ValueError):
            measure.parse_offsets('ERROR TimeoutException')

    def test_foreign_containers_of_same_project(self):
        mine = '/repo/bench/compose.yml'
        found = [('ad-lab-bench-kafka', mine), ('ad-lab-bench-postgres', '/other/bench/compose.yml')]

        self.assertEqual(measure.foreign_project_containers(found, mine), ['ad-lab-bench-postgres'])


def event_result(repeat=1, passed=True, valid=True, p95=5.0, seconds=20.0, dropped=(0, 0), fingerprint='f'):
    return {'condition': {'id': 'kafka-500', 'method': 'kafka', 'rate': 500}, 'repeat': repeat, 'passed': passed,
            'processed': passed, 'generator_limit': [],
            'valid': valid, 'fingerprint': fingerprint, 'dropped': {'warm': dropped[0], 'main': dropped[1]},
            'accepted_ms': {'p50': 1.0, 'p95': p95, 'p99': 9.0}, 'ratio_429': 0.0, 'ratio_503': 0.0,
            'ratio_connection_error': 0.0, 'completion': {'seconds_until_all_charged': seconds}}


class SummaryTest(unittest.TestCase):

    def summary(self, results, repeats=3):
        return measure.summarize(results, 'm1', repeats, 'f', load_decisions=None)['kafka-500']

    def test_failed_run_keeps_latency_but_not_completion_time(self):
        entry = self.summary([event_result(1), event_result(2, passed=False, p95=7.0, seconds=300.0)])

        self.assertEqual(entry['values']['202 p95 ms'], {'median': 6.0, 'min': 5.0, 'max': 7.0, 'n': 2})
        self.assertEqual(entry['values']['모두 과금까지 s'], {'median': 20.0, 'min': 20.0, 'max': 20.0, 'n': 1})
        self.assertEqual(entry['incomplete'], 1)
        self.assertFalse(entry['passed'])

    def test_invalid_run_is_excluded_but_its_dropped_iterations_are_shown(self):
        entry = self.summary([event_result(1), event_result(2, passed=False, valid=False, p95=99.0,
                                                            dropped=(3, 7))])

        self.assertEqual(entry['values']['202 p95 ms']['max'], 5.0)
        self.assertEqual(entry['dropped'], {'warm': [0, 3], 'main': [0, 7]})
        self.assertEqual(entry['invalid'], 1)

    def test_failed_run_without_measurements_stays_visible(self):
        broken = {'condition': {'id': 'kafka-500'}, 'repeat': 1, 'passed': False, 'valid': False,
                  'fingerprint': 'f', 'error': 'RuntimeError: x'}

        entry = self.summary([broken])

        self.assertEqual((entry['repeats'], entry['invalid'], entry['passed']), (1, 1, False))

    def test_failure_reason_of_a_valid_run_is_listed(self):
        failed = dict(event_result(1, passed=False), failure='collector 프로세스가 부하 중에 죽었습니다')

        entry = self.summary([failed])

        self.assertEqual(entry['problems'], ['1회: collector 프로세스가 부하 중에 죽었습니다'])

    def test_ignores_other_configurations_and_extra_repeats(self):
        entry = self.summary([event_result(1), event_result(2, fingerprint='old', p95=50.0),
                              event_result(3, p95=60.0)], repeats=2)

        self.assertEqual(entry['repeats'], 1)
        self.assertEqual(entry['values']['202 p95 ms']['max'], 5.0)


def decision_result(isolation, bounds, repeat=1, valid=True):
    return {'condition': {'id': f'delay-{isolation}-500', 'fault': 'delay', 'isolation': isolation, 'rate': 500},
            'repeat': repeat, 'passed': valid, 'valid': valid, 'fingerprint': 'f',
            'dropped': {'warm': 0, 'main': 0}, 'first_block': bounds, 'whole': None, 'dsp_calls': {'total': {}},
            'inflight_max': {}, 'requests_log': isolation}


class CircuitSplitTest(unittest.TestCase):

    LOGS = {'on': [decision(1000), decision(1500), decision(1900)],
            'off': [decision(5000), decision(5050), decision(5500), decision(5900)]}

    def summarize(self, results):
        return measure.summarize(results, 'm2', 3, 'f', load_decisions=self.LOGS.__getitem__)

    def test_isolation_off_is_split_at_the_offset_of_the_paired_on_run(self):
        # 짝이 나중에 측정돼도 요약에서 나눈다
        summary = self.summarize([decision_result('off', None),
                                  decision_result('on', {'lower_ms': 100, 'upper_ms': 180})])

        self.assertEqual(summary['delay-off-500']['phases']['before']['requests']['median'], 2)
        self.assertEqual(summary['delay-off-500']['phases']['after']['requests']['median'], 2)
        self.assertEqual(summary['delay-on-500']['phases']['before']['requests']['median'], 1)

    def test_only_whole_when_circuit_did_not_open_or_pair_is_missing(self):
        summary = self.summarize([decision_result('on', None), decision_result('off', None),
                                  decision_result('off', None, repeat=2)])

        self.assertEqual(list(summary['delay-off-500']['phases']), ['whole'])
        self.assertEqual(list(summary['delay-on-500']['phases']), ['whole'])

    def test_outcome_ratios_have_median_and_range(self):
        summary = self.summarize([decision_result('on', None)])

        ratio = summary['delay-on-500']['phases']['whole']['ratios']['FILLED_none']
        self.assertEqual(ratio, {'median': 1.0, 'min': 1.0, 'max': 1.0, 'n': 1})

    def test_missing_app_metrics_are_left_out_not_counted_as_zero(self):
        alive = decision_result('on', None)
        alive['dsp_calls'] = {'total': {'bulkhead': 8}, 'before': {'bulkhead': 5}, 'after': {'bulkhead': 3}}
        dead = decision_result('on', None, repeat=2)
        dead.update(dsp_calls=None, passed=False, failure='serving 프로세스가 부하 중에 죽었습니다')

        values = self.summarize([alive, dead])['delay-on-500']['values']

        self.assertEqual(values['bulkhead 전체'], {'median': 8, 'min': 8, 'max': 8, 'n': 1})
        self.assertEqual(values['bulkhead 최초 차단 관측 전']['median'], 5)
        self.assertEqual(values['bulkhead 최초 차단 관측 후']['median'], 3)
        self.assertEqual(values['circuit_open 전체']['n'], 1)


class GeneratorLimitSummaryTest(unittest.TestCase):

    def test_short_load_is_not_a_normal_result_but_keeps_processing_time(self):
        short = event_result(1, passed=False)
        short.update(processed=True, generator_limit=['보낸 요청이 계획보다 적습니다'])

        entry = measure.summarize([short], 'm1', 3, 'f', load_decisions=None)['kafka-500']

        self.assertTrue(entry['generator_limit'])
        self.assertFalse(entry['passed'])
        self.assertEqual(entry['incomplete'], 0)
        self.assertEqual(entry['values']['모두 과금까지 s']['n'], 1)
        self.assertEqual(entry['problems'], ['1회: 부하 발생기 한계(본 부하): 보낸 요청이 계획보다 적습니다'])


def sample(t, ends, committed, receipts=None, ledger=None):
    return {'t': t, 'ends': ends, 'committed': committed, 'receipts': receipts, 'ledger': ledger}


class ObservationTest(unittest.TestCase):

    def test_catch_up_is_reaching_the_offsets_at_restart(self):
        samples = [sample(1, {0: 10, 1: 10}, {0: 5, 1: 5}), sample(2, {0: 20, 1: 20}, {0: 10, 1: 9}),
                   sample(3, {0: 30, 1: 30}, {0: 12, 1: 10}), sample(4, {0: 40, 1: 40}, {0: 40, 1: 40})]

        self.assertEqual(measure.caught_up_at(samples, {0: 10, 1: 10}), 3)
        self.assertIsNone(measure.caught_up_at(samples, {0: 99, 1: 1}))

    def test_first_commit_after_restart(self):
        samples = [sample(1, {0: 9}, {0: 4}), sample(2, {0: 9}, {0: 4}), sample(3, {0: 9}, {0: 6})]

        self.assertEqual(measure.first_commit_at(samples, {0: 4}), 3)

    def test_completion_is_the_first_of_two_equal_done_samples_after_load_end(self):
        done = ({0: 5}, {0: 5}, 5, 4)
        samples = [sample(1, *done), sample(2, *done), sample(3, {0: 6}, {0: 5}, 5, 4), sample(4, {0: 6}, {0: 6}),
                   sample(5, {0: 6}, {0: 6}, 6, 4), sample(6, {0: 6}, {0: 6}, 6, 4)]

        self.assertEqual(measure.completed_at(samples, 4, 'kafka', not_before=2.5)['t'], 5)
        self.assertIsNone(measure.completed_at(samples, 5, 'kafka', not_before=2.5))

    def test_sync_completion_needs_ledger_and_stable_receipts(self):
        samples = [sample(1, None, None, 3, 4), sample(2, None, None, 4, 4), sample(3, None, None, 4, 4)]

        self.assertEqual(measure.completed_at(samples, 4, 'sync', not_before=0)['t'], 2)


class CallSplitTest(unittest.TestCase):

    def test_calls_are_split_at_the_block_snapshot(self):
        split = measure.split_calls({'bulkhead': 1, 'timeout': 2, 'circuit_open': 0},
                                    {'bulkhead': 6, 'timeout': 40, 'circuit_open': 3},
                                    {'bulkhead': 6, 'timeout': 44, 'circuit_open': 900})

        self.assertEqual(split['before'], {'bulkhead': 5, 'timeout': 38, 'circuit_open': 3})
        self.assertEqual(split['after'], {'timeout': 4, 'circuit_open': 897})
        self.assertEqual(split['total'], {'bulkhead': 5, 'timeout': 42, 'circuit_open': 900})

    def test_without_block_or_final_metrics(self):
        self.assertEqual(measure.split_calls({'bulkhead': 0}, None, {'bulkhead': 2}), {'total': {'bulkhead': 2}})
        self.assertIsNone(measure.split_calls({'bulkhead': 0}, None, None))


class ShortfallTest(unittest.TestCase):

    def check(self, http_reqs=5000, dropped=0, first=0, last=9998):
        return measure.load_shortfall(rate=500, seconds=10, http_reqs=http_reqs, dropped=dropped,
                                      first_start=first, last_start=last)

    def test_planned_load_is_fine_within_tolerance(self):
        self.assertEqual(self.check(), [])
        self.assertEqual(self.check(http_reqs=4976, last=9600), [])

    def test_shortfalls_are_reported(self):
        for reasons in (self.check(http_reqs=4970), self.check(dropped=1), self.check(last=10_600),
                        self.check(last=9400), self.check(http_reqs=0, first=None, last=None)):
            self.assertTrue(reasons)


class OwnershipTest(unittest.TestCase):

    def test_volume_without_this_repository_label_is_foreign(self):
        volumes = [('p_postgres-data', '/repo'), ('p_kafka-data', ''), ('p_old', '/other')]

        self.assertEqual(measure.foreign_volumes(volumes, '/repo'), ['p_kafka-data', 'p_old'])

    def test_fingerprint_changes_with_environment(self):
        parts = {'environment': {'docker': 'CPU 5'}, 'seed': 1}

        self.assertEqual(measure.fingerprint(parts), measure.fingerprint(dict(reversed(parts.items()))))
        self.assertNotEqual(measure.fingerprint(parts),
                            measure.fingerprint({**parts, 'environment': {'docker': 'CPU 4'}}))

class ConditionTest(unittest.TestCase):

    def test_m1_adds_six_consumers_at_high_rates(self):
        found = {c['id']: c.get('concurrency') for c in run.conditions('m1')}

        self.assertEqual(sorted(found), sorted([
            'sync-500', 'sync-1000', 'sync-3000', 'kafka-500', 'kafka-1000', 'kafka-3000',
            'kafka-c6-1000', 'kafka-c6-3000']))
        self.assertEqual((found['kafka-1000'], found['kafka-c6-1000']), (3, 6))

    def test_m2_shares_the_normal_500_run_between_limit_and_fault(self):
        found = run.conditions('m2')
        ids = [c['id'] for c in found]

        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(sorted(c['id'] for c in found if 'M2a' in c['groups']),
                         sorted(f'normal-on-{rate}' for rate in (250, 500, 750, 1000)))
        self.assertEqual(sorted(c['id'] for c in found if 'M2b' in c['groups']),
                         sorted(f'{fault}-{iso}-500' for fault in ('normal', 'delay', 'error') for iso in ('on', 'off')))

    def test_m3_runs_at_500(self):
        self.assertEqual([c['id'] for c in run.conditions('m3')], ['kill-500', 'kill-500-session10s'])


class MaxBatchExperimentTest(unittest.TestCase):

    BATCH = run.DEFAULT_MAX_BATCH

    def test_m4_compares_one_by_one_with_the_default_batch(self):
        found = {c['id']: c for c in run.conditions('m4')}
        b = f'b{self.BATCH}'

        self.assertEqual(list(found), ['b1-c3-3000', f'{b}-c3-3000', 'b1-c6-3000', f'{b}-c6-3000',
                                       'b1-c3-1000', f'{b}-c3-1000', f'{b}-kill-3000-session10s'])
        self.assertTrue(all(c['method'] == 'kafka' for c in found.values()))
        self.assertEqual((found['b1-c6-3000']['max_batch'], found['b1-c6-3000']['concurrency']), (1, 6))
        kill = found[f'{b}-kill-3000-session10s']
        self.assertEqual((kill['rate'], kill['concurrency'], kill['session_timeout_ms'], kill['max_batch'],
                          kill['kill']), (3000, 3, 10_000, self.BATCH, True))

    def test_m4_smoke_is_one_batch_condition_and_only_selects_one(self):
        parse = run.parser().parse_args

        self.assertEqual([c['id'] for c in run.selected('m4', parse(['m4', '--smoke']))], [f'b{self.BATCH}-c3-1000'])
        self.assertEqual([c['id'] for c in run.selected('m4', parse(['m4', '--only', 'b1-c6-3000']))], ['b1-c6-3000'])

    def test_kill_condition_has_a_longer_smoke_load_like_m3(self):
        kill = run.conditions('m4')[-1]

        self.assertEqual(run.durations('m4', True, kill), run.durations('m3', True))
        self.assertEqual(run.durations('m4', True), run.durations('m1', True))
        self.assertEqual(run.durations('m4', False, kill), (30, 30))

    def test_all_does_not_include_m4(self):
        self.assertEqual(run.experiments_of('all'), ('m1', 'm2', 'm3'))
        self.assertEqual(run.experiments_of('m4'), ('m4',))


def ledger_point(t, ledger):
    return {'t': t, 'ledger': ledger}


class LedgerRateTest(unittest.TestCase):

    def test_counts_only_samples_within_the_load_from_the_first_request(self):
        series = [ledger_point(0.1, 100), ledger_point(1.1, 100), ledger_point(1.6, None), ledger_point(11.1, 5100),
                  ledger_point(21.1, 10100), ledger_point(31.5, 99999)]

        # 첫 요청(1.0초) 전의 표본은 빼고, 1.0~31.0초 안의 첫 표본과 마지막 표본을 쓴다
        self.assertEqual(measure.ledger_rate(series, 1.0, 30),
                         {'from_s': 1.1, 'to_s': 21.1, 'ledger_from': 100, 'ledger_to': 10100, 'per_second': 500.0})

    def test_none_without_first_request_or_two_counted_samples(self):
        series = [ledger_point(0.1, 1), ledger_point(2.0, 2), ledger_point(3.0, 3)]

        self.assertIsNone(measure.ledger_rate(series, None, 30))
        self.assertIsNone(measure.ledger_rate(series, 2.5, 30))
        self.assertIsNone(measure.ledger_rate([ledger_point(2.0, 1), ledger_point(2.5, None)], 1.0, 30))

    def test_summary_has_median_over_valid_runs(self):
        results = [dict(event_result(1), ledger_rate={'per_second': 600.0}),
                   dict(event_result(2), ledger_rate={'per_second': 700.0}),
                   dict(event_result(3, passed=False, valid=False), ledger_rate={'per_second': 9.0})]

        values = measure.summarize(results, 'm4', 3, 'f', load_decisions=None)['kafka-500']['values']

        self.assertEqual(values['부하 중 원장 증가 건/초'], {'median': 650.0, 'min': 600.0, 'max': 700.0, 'n': 2})


class MaxBatchVerdictTest(unittest.TestCase):
    """Docker, k6, DB를 스텁으로 바꿔 event_experiment의 M4 경로를 확인한다."""

    BATCH = run.DEFAULT_MAX_BATCH
    KILL = f'b{run.DEFAULT_MAX_BATCH}-kill-3000-session10s'
    PLAIN = 'b1-c6-3000'
    SESSION = '--spring.kafka.consumer.properties.session.timeout.ms=10000'

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = pathlib.Path(directory.name)
        self.workers = []

    def log(self, name, max_poll=None, session=10_000):
        lines = [f'session.timeout.ms = {session}', 'partitions assigned:']
        if max_poll is not None:
            lines.append(f'max.poll.records = {max_poll}')
        (self.directory / f'{name}.log').write_text('\n'.join(lines))

    def experiment(self, condition_id):
        condition = next(c for c in run.conditions('m4') if c['id'] == condition_id)
        process = types.SimpleNamespace(poll=lambda: None)

        def app(role, **options):
            if role == 'worker':
                self.workers.append((options['extra'], options['concurrency']))
            return process

        def kill_and_restart(run_, load, worker, after, warm_messages, rate, worker_args, concurrency):
            self.workers.append((worker_args, concurrency))
            killed = {'restarted_at': 1010.0, 'restart_ends': {0: 100}, 'restart_committed': {0: 10},
                      'backlogged_before_kill': True, 'backlog_at_kill': 9000}
            return killed, 1.0, process, []

        # 첫 요청은 main_started(1000초)의 1초 뒤다
        samples = [{'t': 1000.0 + t, 'ends': {0: 10 * t}, 'committed': {0: 10 * t}, 'receipts': 10 * t,
                    'ledger': 10 * t} for t in range(0, 41, 2)]

        def run_load(run_, phase, method, plan, rate, seconds, before_observing=None, accepted_before=0,
                     series=False):
            context = before_observing(None) if before_observing else None
            outcome = {'log': [('i', 'e', 202, 1_001_000, 5.0)], 'reasons': [], 'short': [], 'counts': {},
                       'pressure': None, 'statuses': dict.fromkeys(run.STATUSES, 0), 'data': {'metrics': {}}}
            completion = {'drained': True, 'observed_at': 1040.0, 'messages': 1, 'interval_seconds': 1,
                          'already_done_at_first_poll': False, 'samples': samples}
            return outcome, completion, context

        fake = types.SimpleNamespace(directory=self.directory, app=app,
                                     session=types.SimpleNamespace(token_checked=True, seed=1))
        stubs = {'run_load': run_load, 'kill_and_restart': kill_and_restart,
                 'seed_events': lambda *_: (None, {}), 'acceptance_records': lambda *_: (set(), True),
                 'ledger_rows': lambda *_: [], 'epoch': lambda _: None, 'cpu_seconds': lambda _: 1.0,
                 'http': lambda *_: (200, ''), 'run_command': lambda *_: '',
                 'DbMonitor': lambda _: types.SimpleNamespace(finish=lambda: {'samples': 0})}
        with mock.patch.multiple(run, **stubs), mock.patch.object(run.time, 'time', lambda: 1000.0), \
                mock.patch.object(run.audit, 'audit', lambda *_: {'valid': True, 'passed': True}):
            return run.event_experiment(fake, condition, 30, 30, False, 'm4')

    def verdict(self, result):
        return result['valid'], result['processed'], result['passed']

    def test_restarted_worker_gets_the_same_max_batch(self):
        for name in ('worker', 'worker-restarted'):
            self.log(name, self.BATCH)

        self.experiment(self.KILL)

        expected = ([self.SESSION, f'--adlab.kafka.max-batch={self.BATCH}'], 3)
        self.assertEqual(self.workers, [expected, expected])

    def test_missing_or_different_max_poll_records_fails_the_run(self):
        for found in (None, 500):
            with self.subTest(found=found):
                self.log('worker', found)

                result = self.experiment(self.PLAIN)

                self.assertEqual(self.verdict(result), (False, False, False))
                self.assertIn('max.poll.records', result['invalid_reasons'][0])

    def test_kill_condition_checks_both_settings_of_both_workers(self):
        for wrong in ('worker', 'worker-restarted'):
            for setting, broken in (('max.poll.records', {'max_poll': None}),
                                    ('max.poll.records', {'max_poll': 1}),
                                    ('session.timeout.ms', {'session': 45_000})):
                with self.subTest(wrong=wrong, broken=broken):
                    for name in ('worker', 'worker-restarted'):
                        self.log(name, **{'max_poll': self.BATCH, **(broken if name == wrong else {})})

                    result = self.experiment(self.KILL)

                    self.assertEqual(self.verdict(result), (False, False, False))
                    self.assertEqual(len(result['invalid_reasons']), 1)
                    self.assertIn(setting, result['invalid_reasons'][0])

    def test_backlog_warning_alone_does_not_fail_the_kill_run(self):
        for name in ('worker', 'worker-restarted'):
            self.log(name, self.BATCH)

        result = self.experiment(self.KILL)

        self.assertEqual(self.verdict(result), (True, True, True))
        self.assertEqual(len(result['warnings']), 1)
        self.assertNotIn('failure', result)

    def test_ledger_rate_starts_at_the_first_request(self):
        self.log('worker', 1)

        result = self.experiment(self.PLAIN)

        self.assertEqual(self.verdict(result), (True, True, True))
        self.assertEqual((result['ledger_rate']['from_s'], result['ledger_rate']['to_s']), (2.0, 30.0))


def load_samples(arrival, processed, seconds, step=0.6):
    """초당 arrival건이 들어와 초당 processed건을 커밋하는 표본. 부하는 0초부터 seconds초까지다."""
    total = arrival * seconds
    samples = []
    for n in range(int((seconds + 6) / step) + 1):
        t = n * step
        end = round(min(arrival * t, total))
        samples.append(sample(t, {0: 1000 + end}, {0: 1000 + round(min(processed * t, end))}))
    return samples


class ThroughputTest(unittest.TestCase):

    def judge(self, arrival, processed, rate=1000, seconds=30):
        return measure.load_processing(load_samples(arrival, processed, seconds), rate, load_start=0.0,
                                       load_end=float(seconds))

    def test_slightly_slower_than_arrival_is_not_keeping_up(self):
        found = self.judge(1000, 970)

        self.assertFalse(found['followed'])
        self.assertAlmostEqual(found['per_second'], 970, delta=1)
        # 잔여는 부하가 끝난 순간의 값이다. 그 뒤 표본까지 처리한 몫을 빼지 않는다
        self.assertAlmostEqual(found['residual'], 900, delta=2)
        self.assertFalse(found['inflow_short'])

    def test_residual_within_two_percent_of_inflow_is_keeping_up(self):
        found = self.judge(1000, 990)

        self.assertTrue(found['followed'])
        self.assertIsNone(found['per_second'])

    def test_short_inflow_is_reported_even_without_backlog(self):
        found = self.judge(800, 5000)

        self.assertTrue(found['followed'])
        self.assertTrue(found['inflow_short'])
        self.assertAlmostEqual(found['inflow_per_second'], 800, delta=1)

    def test_nothing_to_judge_without_offsets_or_load(self):
        self.assertIsNone(measure.load_processing([sample(0, None, None, 1, 1)], 500, 0.0, 10.0))
        self.assertIsNone(measure.load_processing(load_samples(500, 500, 10), 500, None, None))

    def test_backlog_before_kill_is_more_than_one_second_of_arrivals(self):
        self.assertFalse(measure.backlogged({0: 1000, 1: 1000}, {0: 750, 1: 750}, rate=500))
        self.assertTrue(measure.backlogged({0: 1000, 1: 1000}, {0: 749, 1: 750}, rate=500))


class DspNotCalledTest(unittest.TestCase):

    def test_timeout_is_not_counted_as_not_called(self):
        stats = measure.decision_stats([
            decision(0), decision(1, outcome='PARTIAL', reason='DSP_REJECTED'),
            decision(2, outcome='PARTIAL', reason='DSP_TIMEOUT'),
            decision(3, outcome='PARTIAL', reason='INSUFFICIENT_ELIGIBLE_ADS'),
            decision(4, outcome='PARTIAL', reason='DSP_ERROR'), decision(5, status=503, outcome='-')])

        self.assertEqual(measure.dsp_not_called(stats), {'DSP_REJECTED': 1 / 6, 'NOT_CALLED': 1 / 6, 'total': 2 / 6})

    def test_calls_that_ended_without_being_sent(self):
        calls = {'timeout': 50, 'bid': 100, 'bulkhead': 7, 'circuit_open': 900, 'error': 1}

        self.assertEqual(measure.dsp_attempts(calls, sent=140),
                         {'sent': 140, 'timeout': 50, 'ended_unsent': 11})
        self.assertIsNone(measure.dsp_attempts(None, None))

    def test_no_time_is_a_rejection_that_was_never_sent(self):
        self.assertEqual(measure.dsp_attempts({'success': 100, 'no_time': 7}, sent=100),
                         {'sent': 100, 'timeout': 0, 'ended_unsent': 0})


class PressureTest(unittest.TestCase):

    def test_concurrent_requests_are_rate_times_latency(self):
        self.assertEqual(measure.load_pressure(3000, 774.0, 4000),
                         {'p50_ms': 774.0, 'concurrent_estimate': 2322, 'vus_max': 4000})

    def test_file_descriptor_limit_is_raised_only_when_low(self):
        self.assertEqual(measure.nofile_target(256, 1_000_000, 20_000), 20_000)
        self.assertEqual(measure.nofile_target(256, 10_240, 20_000), 10_240)
        self.assertIsNone(measure.nofile_target(1_048_576, 1_048_576, 20_000))


class DbSampleTest(unittest.TestCase):

    def test_parses_and_combines_samples(self):
        self.assertEqual(measure.parse_percent('163.25%\n'), 163.25)
        samples = [{'cpu_percent': 100.0, 'waits': {'CPU': 2, 'IO:WalSync': 1}},
                   {'cpu_percent': 180.0, 'waits': {'IO:WalSync': 3}},
                   {'cpu_percent': None, 'waits': None}]

        self.assertEqual(measure.db_summary(samples), {
            'samples': 2, 'cpu_percent_median': 140.0, 'cpu_percent_max': 180.0,
            'waits': {'IO:WalSync': 4, 'CPU': 2}})
        self.assertEqual(measure.db_summary([])['cpu_percent_median'], None)

    def test_summary_reports_samples_errors_and_waits_per_sample(self):
        first, second = event_result(1), event_result(2)
        first['db'] = {'samples': 6, 'errors': 0, 'waits': {'IO:WalSync': 12}, 'cpu_percent_median': 90.0}
        second['db'] = {'samples': 2, 'errors': 4, 'waits': {'IO:WalSync': 4, 'CPU': 2}, 'cpu_percent_median': 80.0}

        entry = measure.summarize([first, second], 'm1', 3, 'f', load_decisions=None)['kafka-500']

        self.assertEqual(entry['db'], {'samples': 8, 'errors': 4,
                                       'waits_per_sample': {'IO:WalSync': 2.0, 'CPU': 0.25}})


class PlanTimeTest(unittest.TestCase):

    def test_backlog_adds_drain_time_to_both_phases(self):
        self.assertEqual(measure.drain_seconds(rate=3000, seconds=30, throughput=900), 70)
        self.assertEqual(measure.drain_seconds(rate=500, seconds=30, throughput=900), 0)
        self.assertEqual(measure.drain_seconds(rate=3000, seconds=30, throughput=None), 0)


class NewSummaryTest(unittest.TestCase):

    def test_processing_rate_comes_only_from_runs_that_fell_behind(self):
        behind = event_result(1)
        behind['throughput'] = {'followed': False, 'per_second': 830.0, 'residual': 9000, 'inflow_short': False}
        followed = event_result(2)
        followed['throughput'] = {'followed': True, 'per_second': None, 'residual': 3, 'inflow_short': False}

        entry = measure.summarize([behind, followed], 'm1', 3, 'f', load_decisions=None)['kafka-500']

        self.assertEqual(entry['values']['worker 처리량 건/초']['median'], 830.0)
        self.assertEqual(entry['values']['부하 종료 때 잔여 적체 건']['n'], 2)
        self.assertEqual(entry['followed'], 1)

    def test_warnings_are_listed(self):
        warned = dict(event_result(1), warnings=['종료 직전에 적체가 있었습니다'])

        entry = measure.summarize([warned], 'm3', 3, 'f', load_decisions=None)['kafka-500']

        self.assertEqual(entry['problems'], ['1회: 주의: 종료 직전에 적체가 있었습니다'])
        self.assertTrue(entry['warned'])

    def test_generator_limit_of_warmup_only_is_visible_by_phase(self):
        run_ = dict(event_result(1, passed=False), processed=True, generator_limit=[],
                    generator_limit_warm=['k6가 반복 9건을 버렸습니다'])

        entry = measure.summarize([run_], 'm1', 3, 'f', load_decisions=None)['kafka-500']

        self.assertEqual(entry['generator_limit_phases'], ['워밍업'])
        self.assertTrue(entry['generator_limit'])
        self.assertEqual(entry['problems'], ['1회: 부하 발생기 한계(워밍업): k6가 반복 9건을 버렸습니다'])

    def test_resume_reuses_a_valid_result_even_with_generator_limit(self):
        limited = {'valid': True, 'passed': False, 'fingerprint': 'f', 'generator_limit_warm': ['x']}

        self.assertTrue(measure.reusable(limited, 'f'))
        self.assertFalse(measure.reusable(limited, 'other'))
        self.assertFalse(measure.reusable(dict(limited, valid=False), 'f'))

    def test_decision_limit_values(self):
        result = decision_result('on', None)

        values = measure.summarize(
            [result], 'm2', 3, 'f', load_decisions=lambda _: [
                decision(0, 10), decision(1, 20, 503, '-'), decision(2, 30, outcome='PARTIAL', reason='DSP_REJECTED'),
                decision(3, 40, outcome='PARTIAL', reason='DSP_TIMEOUT')])['delay-on-500']['values']

        self.assertEqual(values['503 비율']['median'], 0.25)
        self.assertEqual(values['DSP를 부르지 않음 비율']['median'], 0.25)
        self.assertEqual(values['DSP_TIMEOUT 비율']['median'], 0.25)
        self.assertEqual(values['결정 p99 ms']['median'], 40)


class InterferenceTest(unittest.TestCase):

    def test_anything_that_appeared_during_a_run_makes_it_invalid(self):
        self.assertEqual(measure.interference([], [], on_ac=True), [])
        reasons = measure.interference(['other (mysql:9.7)'], ['12 80% java -jar x'], on_ac=False)

        self.assertEqual(len(reasons), 3)
        self.assertIn('other (mysql:9.7)', reasons[0])


class DecisionExperimentOptionsTest(unittest.TestCase):
    """M6이 쓰는 데우는 단계와 본 부하 동안의 컨텍스트. 앱과 k6는 흉내 낸다."""

    CONDITION = {'id': 'delay-500', 'fault': 'delay', 'isolation': 'on', 'rate': 500}

    def experiment(self, short=(), failures=None, found_reasons=(), **options):
        events, failures = [], failures or {}
        current = types.SimpleNamespace(directory=pathlib.Path('/nowhere'), stage='', app=lambda *a, **k: 'app',
                                        finish=lambda load, timeout: 0)
        self.current = current

        def outcome(_, phase, load, exit_code, rate, seconds):
            events.append(f'end {phase}')
            return {'requests': [(1000, 1.0, 200, 'FILLED', 'none')], 'stats': {}, 'counts': {'http_reqs': 1},
                    'short': ['적게 보냄'] if phase in short else [], 'pressure': None,
                    'reasons': [f'{phase}: 예상하지 못한 응답'] if phase in found_reasons else []}

        def watch(_, load, before):
            return (1.0, 1.2504, {'calls': {}, 'inflight': {float('inf'): 0}}, None), {}

        metrics = {'calls': {}, 'inflight': {float('inf'): 0}}

        with mock.patch.multiple(run, seed_placement=mock.DEFAULT, psql=mock.DEFAULT, mock_fault=mock.DEFAULT,
                                 wait_circuit_closed=mock.DEFAULT, cpu_seconds=mock.DEFAULT,
                                 cpu_used=mock.DEFAULT, DbMonitor=mock.DEFAULT, scalar=mock.DEFAULT) as patched, \
                mock.patch.object(run, 'decision_load', side_effect=lambda _, label, rate, seconds, wait=True:
                                  events.append(f'load {label} {rate} {seconds}') or ('p', 'summary', 'log')), \
                mock.patch.object(run, 'decision_outcome', side_effect=outcome), \
                mock.patch.object(run, 'watch_circuit', side_effect=failures.get('watch', watch)), \
                mock.patch.object(run, 'serving_metrics', side_effect=failures.get('metrics'), return_value=metrics), \
                mock.patch.object(run, 'dead', return_value=[]):
            patched['scalar'].return_value = '0'
            patched['wait_circuit_closed'].side_effect = failures.get('closed')
            if options.get('beside'):
                options['beside'] = self.beside(events)
            found = run.decision_experiment(current, self.CONDITION, 30, 30, **options)
        return found, events, patched['scalar']

    @contextlib.contextmanager
    def beside(self, events):
        events.append('enter')
        yield
        events.append('exit')

    def test_defaults_run_only_warm_and_main_without_extra_queries(self):
        found, events, scalar = self.experiment()

        self.assertEqual(events, ['load warm 500 30', 'end warm', 'load main 500 30', 'end main'])
        scalar.assert_not_called()
        self.assertNotIn('steps', found)
        self.assertNotIn('existing_decisions', found)
        self.assertTrue(found['passed'])
        self.assertEqual(found['first_block'], {'lower_ms': 0, 'upper_ms': 250, 'upper_ms_exact': mock.ANY})
        self.assertAlmostEqual(found['first_block']['upper_ms_exact'], 250.4)

    def test_steps_run_first_and_beside_covers_the_main_load_only(self):
        found, events, _ = self.experiment(steps=((250, 10),), beside=True)

        self.assertEqual(events, ['load step-250 250 10', 'end step-250', 'load warm 500 30', 'end warm', 'enter',
                                  'load main 500 30', 'exit', 'end main'])
        self.assertEqual(found['existing_decisions'], {'step-250': 0, 'warm': 0, 'main': 0})
        self.assertEqual([step['label'] for step in found['steps']], ['step-250'])

    def test_short_step_is_a_valid_failure(self):
        found, _, _ = self.experiment(short=('step-250',), steps=((250, 10),))

        self.assertEqual(found['generator_limit_warm'], ['step-250: 적게 보냄'])
        self.assertEqual((found['valid'], found['passed']), (True, False))


    def test_errors_from_asking_serving_are_marked(self):
        for place, error in (('closed', RuntimeError('서킷이 닫히지 않음')), ('closed', ValueError('본문')),
                             ('metrics', TimeoutError('timed out')),
                             ('watch', http.client.IncompleteRead(b''))):
            with self.assertRaises(run.ServingFailure, msg=place) as raised:
                self.experiment(failures={place: error})

            self.assertIs(raised.exception.__cause__, error)

    def test_unreadable_metrics_after_the_load_keep_the_result(self):
        before = {'calls': {}, 'inflight': {float('inf'): 0}}
        for error in (RuntimeError('버킷 없음'), TimeoutError('timed out')):
            found, _, _ = self.experiment(failures={'metrics': [before, error]})

            self.assertTrue(found['valid'])
            self.assertIsNone((found['dsp_attempts'] or {}).get('sent'))

    def test_other_errors_are_not_marked(self):
        with self.assertRaises(KeyError):
            self.experiment(failures={'closed': KeyError('ads')})

    def test_findings_of_finished_loads_stay_on_the_run_when_it_fails_later(self):
        with self.assertRaises(run.ServingFailure):
            self.experiment(steps=((250, 10),), found_reasons=('step-250', 'warm'),
                            failures={'closed': RuntimeError('x')})

        self.assertEqual(self.current.load_reasons, ['step-250: 예상하지 못한 응답', 'warm: 예상하지 못한 응답'])
        self.assertEqual(self.current.existing_decisions, {'step-250': 0, 'warm': 0})

    def test_main_findings_are_collected_once(self):
        found, _, _ = self.experiment(found_reasons=('warm', 'main'))

        self.assertEqual(self.current.load_reasons, ['warm: 예상하지 못한 응답', 'main: 예상하지 못한 응답'])
        self.assertEqual(found['invalid_reasons'], self.current.load_reasons)


class InfrastructurePortTest(unittest.TestCase):

    def test_preflight_checks_the_round_trip_port(self):
        checked = []

        class Probe:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def connect_ex(self, address):
                checked.append(address[1])
                return 1

        with mock.patch.multiple(run, on_ac_power=mock.Mock(return_value=True),
                                 other_containers=mock.Mock(return_value=[]), busy_java=mock.Mock(return_value=[]),
                                 run_command=mock.Mock(return_value=''), APP_JAR=pathlib.Path(__file__),
                                 MOCK_JAR=pathlib.Path(__file__)), \
                mock.patch.object(run.shutil, 'which', return_value='k6'), \
                mock.patch.object(run.shutil, 'disk_usage', return_value=types.SimpleNamespace(free=10 ** 12)), \
                mock.patch.object(run.socket, 'socket', Probe):
            run.preflight()

        self.assertIn(17777, checked)


if __name__ == '__main__':
    unittest.main()
