import unittest
from unittest.mock import AsyncMock, patch

from test_yaofd import app, FN, OLD_FN, RNM, STAMP, receipt, task


def report(rid, kind, fn, *, rnm=RNM, cause=None, legacy_cause=None, fd=None, address='Адрес А', **fields):
    raw = {'fiscalDriveNumber': fn, 'fiscalDocumentNumber': fd if fd is not None else rid,
           'fiscalSign': 4000000000 + rid, 'retailPlaceAddress': address, 'userInn': '1111111111',
           'correctionKktReasonCode': cause, 'correctionReasonCode': legacy_cause, **fields}
    compact = {'document_key': kind, 'date': f'12.10.2026 12:{rid:02}:50',
               'date_sort': f'2026-10-12T12:{rid:02}:50', 'kkm_reg_id': rnm, 'kkm_factory_number': '0000011'}
    return app.quick_report_data(compact, raw, rid)


class OperationGroupingTests(unittest.TestCase):
    def test_registration_as_first_document_can_complete_fn_replacement(self):
        closure = report(1, 'close', OLD_FN, fd=100)
        registration = report(2, 'registration', FN, fd=1)
        change = report(3, 'reregistration', FN, cause=8, address='Адрес Б')
        operations = app.quick_registration_operations([change, closure, registration])
        self.assertEqual(len(operations), 2)
        self.assertEqual(operations[-1]['title'], 'Возможная замена ФН')
        self.assertIs(operations[-1]['close'], closure)
        self.assertIs(operations[-1]['report'], registration)

    def test_registration_stays_separate_for_distant_or_ambiguous_closure(self):
        closure = report(1, 'close', OLD_FN)
        registration = report(3, 'registration', FN, fd=1)
        cases = [
            [{**closure, 'sort': '2026-10-10T12:01:50'}],
            [{**closure, 'serial': '0000012'}],
            [report(4, 'close', OLD_FN)],
            [{**closure, 'fn': FN}],
            [closure, report(2, 'close', '1000000000000002')],
        ]
        for closures in cases:
            with self.subTest(closures=closures):
                operations = app.quick_registration_operations([registration, *closures])
                operation = next(item for item in operations if item['report'] is registration)
                self.assertEqual(operation['title'], 'Регистрация ККТ')
                self.assertIsNone(operation['close'])

    def test_replacement_and_later_address_change_are_distinct_operations(self):
        closure = report(1, 'close', OLD_FN, fd=100)
        change = report(2, 'reregistration', FN, fd=1, cause=1, usageConditionSigns=320)
        address = report(3, 'reregistration', FN, cause=8, address='Адрес Б')
        operations = app.quick_registration_operations([address, change, closure])
        self.assertEqual([item['title'] for item in operations], ['Изменение адреса или места расчётов', 'Замена ФН'])
        self.assertEqual(operations[-1]['close']['rid'], 1)
        self.assertEqual(operations[-1]['report']['time'], '12:02')
        self.assertEqual(operations[-1]['report']['fpd'], '4000000002')
        self.assertTrue(change['flags']['Маркированные товары'])
        self.assertFalse(change['flags']['Расчёты только в интернете'])

    def test_missing_and_ambiguous_closures_are_separate(self):
        closures = [report(1, 'close', OLD_FN), report(2, 'close', '1000000000000002')]
        change = report(3, 'reregistration', FN, legacy_cause=1, fd=1)
        operations = app.quick_registration_operations(closures + [change])
        self.assertEqual(len(operations), 3)
        self.assertEqual(operations[0]['title'], 'Замена ФН')
        self.assertIsNone(operations[0]['close'])
        self.assertIn('несколько', operations[0]['notes'][0])
        self.assertTrue(all(item['title'] == 'Закрытие ФН' for item in operations[1:]))
        incomplete = app.quick_registration_operations([change])[0]
        self.assertIn('нет отчёта о закрытии', incomplete['notes'][0])

    def test_pairing_needs_shared_rnm_and_never_uses_another_kkt(self):
        closure = report(1, 'close', OLD_FN, rnm='0000000000000011')
        change = report(2, 'reregistration', FN, fd=1)
        operations = app.quick_registration_operations([closure, change])
        self.assertEqual(len(operations), 2)
        self.assertIsNone(operations[0]['close'])
        self.assertEqual(operations[0]['title'], 'Уточнить причину перерегистрации')

    def test_missing_codes_and_observed_changes_get_hints(self):
        first = report(1, 'close', OLD_FN)
        replacement = report(2, 'reregistration', FN, fd=1)
        unchanged = report(3, 'reregistration', FN)
        address = report(4, 'reregistration', FN, address='Другой адрес')
        operations = app.quick_registration_operations([first, replacement, unchanged, address])
        self.assertEqual([item['title'] for item in operations], [
            'Возможная смена адреса или места', 'Уточнить причину перерегистрации', 'Возможная замена ФН',
        ])
        self.assertEqual(operations[-1]['close']['rid'], 1)

    def test_model_prefers_native_value_and_series_is_only_a_hint(self):
        av = report(1, 'registration', '7384440900000000')
        self.assertEqual(av['model'], 'ФН-1.2 исполнение Ав15-4')
        self.assertIn('Подсказка по серии', av['model_source'])
        inv = report(2, 'registration', '7380440900000000')
        self.assertEqual(inv['model'], 'ФН-1.2 исполнение Ин15-4')
        measured = report(3, 'registration', FN, fiscalDriveModel='Накопитель «ФН-1.2 исполнение Эв15-4»')
        self.assertEqual((measured['model'], measured['model_source']), ('ФН-1.2 исполнение Эв15-4', 'В отчёте'))
        self.assertEqual(report(4, 'registration', FN)['model'], '')

    def test_two_part_versions_can_update_from_legacy(self):
        self.assertTrue(app.version_is_newer('v2.0', '1.6.3'))
        self.assertTrue(app.version_is_newer('v2.1', '2.0'))
        self.assertFalse(app.version_is_newer('v2.0.0', '2.0'))
        self.assertFalse(app.version_is_newer('v1.6.3', '2.0'))


class QuickRegistrationEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def test_quick_search_forces_reports_and_only_kkt_filters(self):
        request = app.SearchRequest(date_from='2026-10-01', date_to='2026-10-02', document_types=['ticket'],
            shift_num='1', load_fns_data=True, irkkt_statuses=['FNS_RESPONSE'],
            query_conditions=[app.QueryCondition(type='fd', completeness='full', data='11'),
                              app.QueryCondition(type='fn', completeness='full', data=FN)])
        with patch.object(app, 'search', new_callable=AsyncMock) as search:
            await app.quick_reregistration_search(request)
        sent = search.await_args.args[0]
        self.assertEqual(set(sent.document_types), {'registration', 'reregistration', 'close'})
        self.assertEqual([condition.type for condition in sent.query_conditions], ['fn'])
        self.assertFalse(sent.load_fns_data)

    async def test_latest_mixed_result_supplies_reports_only(self):
        store = app.DocumentStore()
        try:
            for kind, fd, code, cause in (('ticket', 8, 3, None), ('reregistration', 9, 11, 8)):
                native = receipt(fd, code)
                native.update(correctionKktReasonCode=cause, dateTime=STAMP)
                normalized = app.normalize_result(native, {'native_document_type': kind}, task()['candidate'])
                store.add(normalized)
            store.close()
            with patch.object(app, 'LAST_RESPONSE', {'store_id': store.store_id}):
                result = await app.quick_reregistration(store.store_id, 1, RNM)
                empty = await app.quick_reregistration(store.store_id, 1, 'other')
            self.assertEqual(result['total_operations'], 1)
            self.assertEqual(result['operations'][0]['title'], 'Изменение адреса или места расчётов')
            self.assertEqual(empty['total'], 0)
        finally:
            store.close()
            app.quick_operations_for_store.cache_clear()
            app.remove_unpublished_store(store)
