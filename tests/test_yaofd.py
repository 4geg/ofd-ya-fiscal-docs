"""Offline contract checks for the YaOFD port; never use a real API token."""
import asyncio
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

DATA = tempfile.TemporaryDirectory(prefix='yaofd-check-')
os.environ['APPDATA'] = DATA.name
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import httpx
import ofd_app as app
from fastapi.testclient import TestClient

FN = '9999078900007902'
OLD_FN = '9999078900007588'
RNM = '0000014473045293'
TOKEN = 'offline-test-token'
WHEN = datetime(2026, 10, 12, 12, 34, 56)
STAMP = int(WHEN.replace(tzinfo=timezone.utc).timestamp())


def receipt(fd=1, code=3):
    return {'code': code, 'dateTime': STAMP, 'fiscalDriveNumber': FN,
            'fiscalDocumentNumber': fd, 'fiscalSign': fd + 1234567,
            'shiftNumber': 15, 'kktRegId': RNM, 'kktNumber': '0000022', 'totalSum': 12345,
            'retailAddress': 'Адрес документа', 'items': [{'name': 'Товар', 'quantity': 0, 'sum': 0}]}


def envelope(doc):
    return {'requestmessage': doc, 'meta': {'receiveTimeMs': STAMP * 1000,
                'flcError': False, 'flcValidationErrors': False},
            'responsemessage': {'messageFNS': {'fnsStatus': -101,
                'fnsError': 'Ошибка ФНС из теста', 'fnsTimeMs': STAMP * 1000}},
            'id': f'{RNM}:{doc["fiscalDriveNumber"]}:{doc["fiscalDocumentNumber"]}'}


class Service:
    def __init__(self, count=1):
        self.count = count
        self.calls = []
        self.documents = {}
        self.short_page = False
        self.repeat_page = False
        self.change_count = False
        self.count_calls = 0
        self.busy_once = False
        self.fail_full = False
        self.report_code = 11
        self.missing_shift = False
        self.bad_catalog = False
        self.point_failures_left = 0

    def __call__(self, request):
        path = request.url.path
        body = json.loads(request.content) if request.content else {}
        self.calls.append((path, body, dict(request.url.params), request.headers.get('Ofdapitoken')))
        assert request.headers.get('Ofdapitoken') == TOKEN
        assert 'Authorization' not in request.headers
        if self.busy_once:
            self.busy_once = False
            return httpx.Response(200, json={'code': 3, 'desc': 'thread is busy'})
        if path.endswith('/inn'):
            return httpx.Response(200, json=['7728699517', '2222222222'])
        if path.endswith('/TradePoint'):
            return httpx.Response(200, json={'count': 1, 'trade_points': {'4758': {
                'inn': '2222222222', 'name': 'Торговая точка', 'addr': 'Новый адрес', 'kktcount': 1}}})
        if path.endswith('/KKT'):
            return httpx.Response(200, json={'count': 99 if self.bad_catalog else 2, 'KKT': {
                FN: [{'address': 'Новый адрес', 'kktregid': RNM}],
                OLD_FN: [{'address': 'Старый адрес', 'kktregid': RNM}]}})
        if path.endswith('/KKTbyTradePoint'):
            if self.point_failures_left:
                self.point_failures_left -= 1
                return httpx.Response(503, json={'error': 'temporary failure'})
            return httpx.Response(200, json={'count': 1, 'kkt': {FN: {
                'factory_number_fn': FN, 'register_number_kkt': RNM,
                'factory_number_kkt': '0000022', 'name': 'Касса 1'}}})
        if path.endswith('/getDocCount'):
            self.count_calls += 1
            return httpx.Response(200, json={'count': self.count + int(self.change_count and self.count_calls > 1)})
        if path.endswith('/documents'):
            low, high = map(int, body['interval'].split(','))
            if self.repeat_page and low > 1:
                low, high = 1, high - low + 1
            docs = [receipt(i) for i in range(low, high + 1)]
            if self.short_page:
                docs = docs[:-1]
            self.documents.update({(FN, d['fiscalDocumentNumber']): d for d in docs})
            return httpx.Response(200, json={'count': len(docs), 'items': docs})
        if path.endswith('/getFiscalReport'):
            docs=[]
            for kind in body.get('fiscalDocType', '1,2,3').split(','):
                doc = receipt(int(kind), self.report_code)
                doc['fiscalDriveNumber'] = body['fiscalDriveNumber']
                self.documents[(doc['fiscalDriveNumber'], doc['fiscalDocumentNumber'])] = doc
                docs.append(doc)
            return httpx.Response(200, json={'count': len(docs), 'items': docs})
        if path.endswith('/KKTShift'):
            return httpx.Response(200, json={'fiscalDriveNumber': FN, 'shifts': [{
                'shiftNumber': 15, 'openDateTime': '2026-10-12 12:34:56',
                'closeDateTime': '2026-10-12 12:34:56'}]})
        if path.endswith('/documentsShift'):
            docs = [] if self.missing_shift else [receipt(2, 2), receipt(5, 5)]
            for doc in docs:
                doc['doctype'] = 'open_shift' if doc['code'] == 2 else 'close_shift'
                self.documents[(FN, doc['fiscalDocumentNumber'])] = doc
            return httpx.Response(200, json={'items': docs})
        if path.endswith('/getFiscalDoc'):
            assert request.method == 'POST'
            assert not request.url.query
            assert type(body['fiscalDocumentNumber']) is int  # PDF POST uses a JSON body
            if self.fail_full:
                return httpx.Response(200, json={'code': 1, 'desc': 'Error: Нет доступа к данному ФД'})
            fn = body['fiscalDriveNumber']
            fd = int(body['fiscalDocumentNumber'])
            return httpx.Response(200, json=envelope(self.documents[(fn, fd)]))
        raise AssertionError(path)


def task(kind='receipts', keys=None):
    return {'kind': kind, 'candidate': {'kkm': {'kkmRegId': RNM}, 'drive': {}, 'fs_number': FN},
            'wanted_keys': keys or ['ticket'], 'transaction_types': keys or ['ticket'],
            'date_from': '2026-10-12T00:00:00', 'date_to': '2026-10-12T23:59:59',
            'irkkt_statuses': [], 'shift_num': '', 'load_fns_data': True}


class AsyncContracts(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        asyncio.get_running_loop().slow_callback_duration = 30
        app.YA_HTTP_LOCK = asyncio.Lock()
        self.store = app.DocumentStore()
        self.context = app.SEARCH_STORE.set(self.store)

    async def asyncTearDown(self):
        self.store.close()
        app.SEARCH_STORE.reset(self.context)
        app.remove_unpublished_store(self.store)

    async def fetch(self, service, query=None):
        query = query or task()
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            return await app.get_documents(client, TOKEN, 'org', RNM, FN, query['date_from'],
                query['date_to'], query['transaction_types'], task=query,
                irkkt_statuses=query['irkkt_statuses'], shift_num=query['shift_num'], retries=1)

    async def test_auth_and_delegated_inns(self):
        service = Service()
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            self.assertEqual(await app.authenticate_api_key(client, TOKEN), TOKEN)
            orgs = await app.get_organisations(client, TOKEN)
        self.assertIn('2222222222', orgs[0]['organizationName'])
        self.assertNotIn(TOKEN, json.dumps(orgs))

    async def test_busy_http_200_retries(self):
        service = Service(); service.busy_once = True
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            with patch.object(app.asyncio, 'sleep', return_value=None):
                result = await app.ya_request(client, TOKEN, '/ofdapi/v1/inn', {})
        self.assertEqual(len(service.calls), 2)
        self.assertEqual(len(result), 2)

    async def test_history_fn_not_overwritten_by_current(self):
        service = Service()
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            points = await app.get_retail_places(client, TOKEN, 'org')
            kkms, failed = await app.collect_all_kkms(client, TOKEN, 'org', points)
        self.assertFalse(failed)
        self.assertEqual(len(kkms), 1)
        self.assertEqual({d['fsFactoryNumber'] for d in kkms[0]['fiscalDrives']}, {FN, OLD_FN})
        self.assertEqual(kkms[0]['kkmInternalName'], 'Касса 1')
        req = app.SearchRequest(date_from='2026-10-12', date_to='2026-10-12', address='Старый адрес')
        self.assertTrue(app.kkm_matches_query(kkms[0], req))

    async def test_incomplete_history_is_not_complete_catalog(self):
        service = Service(); service.bad_catalog = True
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            points = await app.get_retail_places(client, TOKEN, 'org')
            kkms, failed = await app.collect_all_kkms(client, TOKEN, 'org', points)
        self.assertTrue(failed)
        self.assertEqual(len(kkms), 1)
        self.assertEqual({d['fsFactoryNumber'] for d in kkms[0]['fiscalDrives']}, {FN, OLD_FN})

    async def test_optional_names_failure_does_not_remove_inventory(self):
        service = Service(); service.point_failures_left = 1
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            points = await app.get_retail_places(client, TOKEN, 'org')
            with patch.object(app.asyncio, 'sleep', return_value=None):
                kkms, failed = await app.collect_all_kkms(client, TOKEN, 'org', points)
        self.assertTrue(failed)
        self.assertEqual(len(kkms), 1)
        self.assertEqual(sum(call[0].endswith('/KKTbyTradePoint') for call in service.calls), 1)
        self.assertEqual(sum(call[0].endswith('/KKT') for call in service.calls), 1)

    async def test_pagination_above_3000_and_raw_metadata(self):
        service = Service(3001)
        data = await self.fetch(service)
        try:
            docs = list(data.documents())
            self.assertEqual(len(docs), 3001)
            self.assertEqual(docs[0]['requestmessage']['totalSum'], 12345)
            self.assertEqual(docs[-1]['requestmessage']['fiscalDocumentNumber'], 3001)
            self.assertIn('messageFNS', docs[0]['responsemessage'])
        finally:
            data.close()
        pages = [body['interval'] for path, body, params, token in service.calls if path.endswith('/documents')]
        self.assertEqual(pages, ['1,3000', '3001,3001'])
        full = [call for call in service.calls if call[0].endswith('/getFiscalDoc')]
        self.assertEqual(len(full), 3001)

    async def test_short_page_fails_instead_of_completeness(self):
        service = Service(2); service.short_page = True
        with self.assertRaisesRegex(ValueError, 'неполная'):
            await self.fetch(service)

    async def test_repeated_page_fails(self):
        service = Service(3001); service.repeat_page = True
        with self.assertRaisesRegex(ValueError, 'повтор|порядок'):
            await self.fetch(service)

    async def test_changing_count_fails(self):
        service = Service(); service.change_count = True
        with self.assertRaisesRegex(ValueError, 'изменилось'):
            await self.fetch(service)

    async def test_denied_full_document_fails(self):
        service = Service(); service.fail_full = True
        with self.assertRaisesRegex(ValueError, 'нет доступа'):
            await self.fetch(service)

    async def test_report_type_uses_requested_fiscal_doc_type(self):
        service = Service()
        data = await self.fetch(service, task('reports', ['reregistration']))
        try:
            doc = next(data.documents())
            row = app.normalize_result(doc, data.metadata(), task()['candidate'])
            self.assertEqual(row['document_key'], 'reregistration')
            self.assertEqual(row['raw']['document'], doc)
        finally:
            data.close()

    async def test_shift_reports_load_full_envelopes(self):
        data = await self.fetch(Service(), task('shifts', ['open_shift', 'close_shift']))
        try:
            self.assertEqual({app.canonical_document_key(d) for d in data.documents()}, {'open_shift', 'close_shift'})
        finally:
            data.close()

    async def test_missing_shift_report_fails(self):
        service = Service(); service.missing_shift = True
        with self.assertRaisesRegex(ValueError, 'отсутствует'):
            await self.fetch(service, task('shifts', ['open_shift']))

    async def test_native_fns_error_filter(self):
        query = task(); query['irkkt_statuses'] = ['FNS_ERROR']
        data = await self.fetch(Service(), query)
        try:
            self.assertEqual(len(list(data.documents())), 1)
        finally:
            data.close()
        query['irkkt_statuses'] = ['FLC_ERROR']
        data = await self.fetch(Service(), query)
        try:
            self.assertEqual(len(list(data.documents())), 0)
        finally:
            data.close()

    async def test_failed_tasks_are_retained_for_retry(self):
        service = Service(); service.short_page = True
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            rows, failures, success = await app.execute_task_batch(client, TOKEN, 'org', [task()],
                concurrency=1, retries=1, stage='Test')
        self.assertEqual(success, 0)
        self.assertEqual(len(failures), 1)
        self.assertEqual(len(rows), 0)
        self.assertNotIn(TOKEN, json.dumps(failures))

    async def test_complete_search_all_three_report_types_and_both_fns(self):
        service = Service()
        def client_factory(**kwargs):
            return httpx.AsyncClient(transport=httpx.MockTransport(service))
        request = app.SearchRequest(date_from='2026-10-12', date_to='2026-10-12')
        with patch.object(app, 'get_active_profile', return_value={'api_key': TOKEN}), \
             patch.object(app, 'create_http_client', side_effect=client_factory):
            result = await app.perform_search(request)
        rows = app.LAST_SEARCH['rows']
        try:
            self.assertTrue(result['completeness']['full_coverage'])
            self.assertEqual(result['total_rows'], 6)
            self.assertEqual({r['document_key'] for r in rows}, {'registration', 'reregistration', 'close'})
            self.assertEqual({r['fs_number'] for r in rows}, {FN, OLD_FN})
            self.assertNotIn(TOKEN, json.dumps(app.LAST_SEARCH['meta']))
        finally:
            app.remove_unpublished_store(app.SEARCH_STORE.get())
            app.SEARCH_STORE.set(self.store)
            app.LAST_SEARCH.update(rows=[], failed_tasks=[], meta={})


class LocalContracts(unittest.TestCase):
    def test_report_planning_preserves_30_day_ui_and_7_day_api_limit(self):
        start, end = datetime(2026, 9, 1), datetime(2026, 9, 30, 23, 59, 59)
        candidate = task()['candidate']
        planned = app.build_document_tasks([candidate], [candidate], [candidate],
            set(app.DOCUMENT_TYPES), start.isoformat(), end.isoformat(), [], '', start, end)
        reports = [x for x in planned if x['kind'] == 'reports']
        self.assertEqual(len(reports), 5)
        for q in reports:
            self.assertLessEqual((datetime.fromisoformat(q['date_to']).date() - datetime.fromisoformat(q['date_from']).date()).days, 6)
            self.assertEqual(set(q['wanted_keys']), {'registration','reregistration','close'})
        self.assertEqual(len([x for x in planned if x['kind'] == 'receipts']), 30)

    def test_unknown_activation_does_not_exclude_registration(self):
        kkm = {'kkmRegId': RNM, 'fsFactoryNumber': FN, 'fiscalDrives': [{'fsFactoryNumber': OLD_FN}]}
        active, close, registration, unknown = app.build_candidates([kkm], WHEN, WHEN, '')
        self.assertEqual(len(registration), 2)
        self.assertEqual(unknown, 0)

    def test_normalization_units_timestamps_and_raw_preservation(self):
        raw = envelope(receipt())
        row = app.normalize_result(raw, {}, task()['candidate'])
        self.assertEqual(row['amount'], '123.45')
        self.assertEqual(row['date'], '12.10.2026 12:34')
        self.assertEqual(row['inserted_at'], '12.10.2026 12:34')
        self.assertEqual(row['fns_status'], -101)
        self.assertEqual(row['raw']['document'], raw)
        self.assertEqual(raw['requestmessage']['items'][0]['quantity'], 0)

    def test_native_errors_and_missing_arrays_are_rejected(self):
        with self.assertRaises(ValueError):
            app.ya_validate({'code': 1, 'desc': 'invalid JWT-token'}, 'items')
        with self.assertRaises(ValueError):
            app.ya_nonnegative_count({'count': -1})
        self.assertEqual(app.ya_validate({'code': 1, 'desc': 'ФД успешно обработан', 'kkt': {}})['code'], 1)

    def test_interface_and_static_assets_and_version_endpoint(self):
        with TestClient(app.app) as client:
            response = client.get('/')
            self.assertEqual(response.status_code, 200)
            self.assertIn('ЯОФД', response.text)
            self.assertIn('resultCoreTypes', response.text)
            self.assertIn('last-viewed', response.text)
            self.assertNotIn('__RELEASE_LINK__', response.text)
            self.assertEqual(client.get('/static/fonts/NotoSans-Variable.ttf').status_code, 200)
            self.assertEqual(client.get('/api/update-check').json()['configured'], False)

    def test_dpapi_profile_isolation_and_no_plaintext_secret(self):
        profile = app.add_or_select_profile(TOKEN, 'Тестовый профиль')
        from config_store import CONFIG_FILE, get_active_profile
        self.assertNotIn(TOKEN, CONFIG_FILE.read_text(encoding='utf-8'))
        self.assertEqual(get_active_profile()['api_key'], TOKEN)
        self.assertIn('YaOFD_Fiscal_Docs', str(CONFIG_FILE))
        app.delete_profile(profile['id'])

    def test_disk_detail_csv_and_json_preserve_native_document(self):
        from config_store import APP_DATA_DIR
        store = app.DocumentStore()
        raw = envelope(receipt())
        try:
            store.add(app.normalize_result(raw, {}, task()['candidate']))
            store.close()
            rows = store.rows()
            compact = next(iter(rows))
            self.assertEqual(rows.detail(rid=compact['row_id'])['raw']['document'], raw)
            filters = app.LocalFilterRequest(store_id=store.store_id)
            csv_data = ''.join(app.stream_export(filters, 'csv'))
            self.assertIn('коп.', csv_data)
            self.assertIn('12345', csv_data)
            self.assertIn('123.45', csv_data)
            exported = json.loads(''.join(part.decode('utf-8') if isinstance(part, bytes) else part for part in app.stream_export(filters, 'json')))
            self.assertEqual(exported[0]['raw']['document'], raw)
        finally:
            store.close()
            app.remove_unpublished_store(store)


if __name__ == '__main__':
    unittest.main()
