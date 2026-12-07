import time
import unittest
from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient

from test_yaofd import app, receipt, task, FN, OLD_FN, TOKEN


class LocalApiTests(unittest.TestCase):
    def test_api_origin_validation_and_token_cache_control(self):
        with TestClient(app.app, base_url='http://127.0.0.1:4884') as client, \
                patch.object(app, 'get_profile_secret', return_value=TOKEN):
            path = '/api/keys/example/reveal'
            for headers in ({'Sec-Fetch-Site': 'cross-site'}, {'Origin': 'http://127.0.0.1:4784'}):
                with self.subTest(headers=headers):
                    response = client.get(path, headers=headers)
                    self.assertEqual(response.status_code, 403)
                    self.assertNotIn(TOKEN, response.text)
            response = client.get(path, headers={'Sec-Fetch-Site': 'same-origin'})
            self.assertEqual(response.json(), {'api_key': TOKEN})
            self.assertEqual(response.headers['Cache-Control'], 'no-store')

    def test_invalid_key_payload_does_not_echo_input(self):
        with TestClient(app.app) as client:
            response = client.post('/api/keys/add', json={'api_key': {'value': TOKEN}})
        self.assertEqual(response.status_code, 422)
        self.assertNotIn(TOKEN, response.text)

    def test_csv_quotes_formula_text_without_changing_numeric_values(self):
        for value in ('=1+1', ' +2', '@SUM(1)', '\ttext', '＝1+1'):
            self.assertEqual(app.csv_cell(value), "'" + value)
        for value in (-100, 0, '00001234', 'ООО «Магазин»'):
            self.assertEqual(app.csv_cell(value), value)


class SearchDurabilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_429_wait_applies_to_the_queue(self):
        gate = app.YaRequestGate()
        gate.configure(8)
        response = httpx.Response(429, headers={'Retry-After': '8'})
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: response)) as client:
            with patch.object(app, 'YA_HTTP_LOCK', gate), self.assertRaises(httpx.HTTPStatusError):
                await app.ya_request(client, TOKEN, '/ofdapi/v1/inn', {}, retries=1)
        self.assertGreater(gate.cooldown_until - time.monotonic(), 7)
        self.assertEqual(gate.active, 0)
        self.assertEqual(gate.limit, 1)

    async def test_small_document_pages_share_a_durable_commit(self):
        store = app.DocumentStore()
        context = app.SEARCH_STORE.set(store)
        docs = iter(receipt(number) for number in range(1, 21))

        async def documents(*args, **kwargs):
            return app.SmallDocumentPage({'items': [next(docs)]})

        try:
            with patch.object(app, 'get_documents', side_effect=documents), \
                    patch.object(app.os, 'fsync', wraps=app.os.fsync) as fsync:
                rows, errors, succeeded = await app.execute_task_batch(
                    None, TOKEN, 'synthetic', [task() for _ in range(20)],
                    concurrency=4, retries=1, stage='synthetic',
                )
            self.assertEqual((len(rows), errors, succeeded), (20, [], 20))
            self.assertEqual(fsync.call_count, 1)
        finally:
            store.close()
            app.remove_unpublished_store(store)
            app.SEARCH_STORE.reset(context)

    async def test_failed_publication_keeps_previous_response_and_retry_context(self):
        previous = {'store_id': 'previous'}
        old_context = {'rows': [], 'failed_tasks': [{'kind': 'reports'}], 'meta': {}}

        async def operation():
            app.LAST_SEARCH.update(failed_tasks=[], meta={'new': True})
            return {'store_id': 'new'}

        with patch.object(app, 'LAST_RESPONSE', previous), patch.object(app, 'LAST_SEARCH', old_context.copy()), \
                patch.object(app, 'persist_search_state', return_value=False), self.assertRaises(ValueError):
            try:
                await app.publish_search_result(operation)
            finally:
                self.assertIs(app.LAST_RESPONSE, previous)
                self.assertEqual(app.LAST_SEARCH, old_context)


class LocalAccessExclusionsTests(unittest.IsolatedAsyncioTestCase):
    def failure(self, fn, scope='fn', code='access_denied'):
        entry = task('reports', ['registration'])
        entry['candidate']['fs_number'] = fn
        return {**entry, 'error_code': code, 'error_scope': scope}

    async def test_saved_denial_does_not_count_as_success_or_leak_into_retry(self):
        failures = [self.failure(FN)]
        original = app.summarise_query_checks(2, 1, failures, 0, 0)
        with patch.object(app, 'LAST_RESPONSE', original), \
                patch.object(app, 'LAST_SEARCH', {'failed_tasks': failures}), \
                patch.object(app, 'get_fn_access_exclusions', return_value={FN}):
            visible = (await app.session())['result']
            self.assertEqual(visible['failed_queries'], [])
            self.assertEqual(visible['access_denied_groups'], [])
            self.assertTrue(visible['completeness']['full_coverage'])
            self.assertEqual(visible['completeness']['planned_queries'], 1)
            self.assertEqual(visible['completeness']['successful_queries'], 1)
            self.assertEqual(app.retry_task_selection(), ([], failures))
        self.assertEqual(original['completeness']['failed_queries'], 1)

    async def test_other_drives_document_denials_and_network_errors_stay_visible(self):
        failures = [self.failure(FN), self.failure(OLD_FN), self.failure(FN, 'document'),
                    self.failure(FN, '', 'request_failed')]
        original = app.summarise_query_checks(6, 2, failures, 1, 0)
        with patch.object(app, 'get_fn_access_exclusions', return_value={FN}):
            visible = app.result_for_ui(original, failures)
        self.assertEqual(visible['completeness']['failed_queries'], 3)
        self.assertEqual(visible['completeness']['catalog_failed_places'], 1)
        self.assertFalse(visible['completeness']['full_coverage'])
        self.assertEqual(visible['access_denied_groups'][0]['fs_number'], OLD_FN)
        self.assertEqual(visible['access_denied_document_query_count'], 1)
        self.assertEqual(visible['request_failure_count'], 1)

    async def test_running_progress_keeps_excluded_failure_for_diagnostics(self):
        store = app.DocumentStore()
        context = app.SEARCH_STORE.set(store)
        try:
            with patch.dict(app.STATE), patch.object(app, 'get_fn_access_exclusions', return_value={FN}), \
                    patch.object(app, 'get_documents', side_effect=app.YaAccessError('denied', scope='fn')):
                _, failures, succeeded = await app.execute_task_batch(
                    None, TOKEN, 'synthetic', [task('reports', ['registration'])],
                    concurrency=1, retries=1, stage='synthetic',
                )
                self.assertEqual(app.STATE['errors'], 0)
            self.assertEqual(succeeded, 0)
            self.assertEqual(len(failures), 1)
            self.assertEqual(failures[0]['error_scope'], 'fn')
        finally:
            store.close()
            app.remove_unpublished_store(store)
            app.SEARCH_STORE.reset(context)
