"""audit.py의 판정 테스트. Docker 없이 돈다: cd bench && python3 -m unittest -v"""
import unittest

import audit


def request(n, status=202, event=None, impression=None):
    return (impression or f'imp-{n}', event or f'e-{n}', status)


def charge(n, amount=10000, impression=None):
    return (impression or f'imp-{n}', 'CHARGE', amount)


SERVED = {f'imp-{n}': 10000 for n in range(1, 10)}


def run(requests, ledger, records=None, complete=True, served=SERVED):
    if records is None:
        records = {event for _, event, status in requests if status == 202}
    return audit.audit(requests, records, complete, served, ledger)


class AuditTest(unittest.TestCase):

    def test_passes_when_ledger_matches_accepted_impressions(self):
        result = run([request(1), request(2)], [charge(1), charge(2)])

        self.assertTrue(result['passed'])
        self.assertTrue(result['valid'])
        self.assertEqual(result['truth'], 2)
        self.assertEqual(result['expected_amount'], 20000)
        self.assertEqual(result['ledger_amount'], 20000)

    def test_missing_and_duplicate_fail_even_when_counts_match(self):
        result = run([request(1), request(2)], [charge(1), charge(1)])

        self.assertFalse(result['passed'])
        self.assertEqual(result['missing'], ['imp-2'])
        self.assertEqual(result['duplicated'], ['imp-1'])

    def test_amount_difference_fails(self):
        served = {'imp-1': 9999, 'imp-2': 10000}

        result = run([request(1), request(2)], [charge(1, 10000), charge(2)], served=served)

        self.assertFalse(result['passed'])
        self.assertEqual(result['wrong_amount'], ['imp-1'])

    def test_unexpected_charge_fails(self):
        result = run([request(1)], [charge(1), charge(2)])

        self.assertFalse(result['passed'])
        self.assertEqual(result['unexpected'], ['imp-2'])

    def test_refused_but_stored_and_charged_passes(self):
        for status in (503, 0):
            result = run([request(1), request(2, status)], [charge(1), charge(2)], records={'e-1', 'e-2'})

            self.assertTrue(result['passed'], status)
            self.assertEqual(result['non_202_event_ids'], {'stored': 1, 'not_stored': 0, 'unknown': 0})

    def test_stored_but_not_charged_is_missing(self):
        result = run([request(1), request(2, 503)], [charge(1)], records={'e-1', 'e-2'})

        self.assertFalse(result['passed'])
        self.assertEqual(result['missing'], ['imp-2'])

    def test_refused_and_not_stored_is_not_expected(self):
        result = run([request(1), request(2, 503), request(3, 429)], [charge(1)])

        self.assertTrue(result['passed'])
        self.assertEqual(result['non_202_event_ids'], {'stored': 0, 'not_stored': 2, 'unknown': 0})

    def test_refused_and_not_stored_but_charged_fails(self):
        result = run([request(1), request(2, 503)], [charge(1), charge(2)])

        self.assertFalse(result['passed'])
        self.assertEqual(result['unexpected'], ['imp-2'])

    def test_incomplete_records_make_the_run_invalid(self):
        result = run([request(1), request(2, 0)], [charge(1)], complete=False)

        self.assertFalse(result['valid'])
        self.assertFalse(result['passed'])
        self.assertEqual(result['non_202_event_ids'], {'stored': 0, 'not_stored': 0, 'unknown': 1})

    def test_accepted_without_record_fails(self):
        result = run([request(1)], [charge(1)], records=set())

        self.assertFalse(result['passed'])
        self.assertEqual(result['accepted_not_stored'], ['e-1'])

    def test_resend_of_accepted_event_is_not_counted_as_unaccepted(self):
        result = run([request(1), request(1, 503)], [charge(1)])

        self.assertTrue(result['passed'])
        self.assertEqual(result['non_202_event_ids'], {'stored': 1, 'not_stored': 0, 'unknown': 0})

    def test_other_event_id_for_same_impression_expects_one_charge(self):
        result = run([request(1), request(1, event='e-1-again')], [charge(1)])

        self.assertTrue(result['passed'])
        self.assertEqual(result['truth'], 1)

    def test_rejected_request_invalidates_the_run(self):
        result = run([request(1), request(2, 403)], [charge(1)])

        self.assertFalse(result['valid'])
        self.assertEqual(result['unexpected_statuses'], {403: 1})

    def test_incomplete_records_are_invalid_even_without_refused_requests(self):
        result = run([request(1)], [charge(1)], complete=False)

        self.assertFalse(result['valid'])
        self.assertFalse(result['passed'])

    def test_no_accepted_request_never_passes(self):
        result = run([request(1, 503), request(2, 0)], [], records=set())

        self.assertTrue(result['valid'])
        self.assertFalse(result['passed'])
        self.assertEqual(result['accepted_requests'], 0)

    def test_stored_refused_only_run_does_not_pass(self):
        result = run([request(1, 503)], [charge(1)], records={'e-1'})

        self.assertFalse(result['passed'])

    def test_counts_refused_requests_by_event_id(self):
        requests = [request(1), request(2, 503), request(2, 0), request(3, 503)]

        result = run(requests, [charge(1), charge(2)], records={'e-1', 'e-2'})

        # 같은 ID를 두 번 보낸 e-2는 어느 요청이 저장됐는지 알 수 없어 ID 하나로 센다
        self.assertEqual(result['non_202_event_ids'], {'stored': 1, 'not_stored': 1, 'unknown': 0})
        self.assertEqual(result['non_202_event_ids_resent'], 1)

    def test_nothing_to_compare_fails(self):
        result = run([], [])

        self.assertFalse(result['valid'])
        self.assertFalse(result['passed'])


if __name__ == '__main__':
    unittest.main()
