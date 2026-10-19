"""Native bounded concurrency, refusal handling and completeness; no live data."""
import asyncio
import json
import unittest
from unittest.mock import patch
import httpx
from test_yaofd import app, TOKEN, FN, RNM, Service, receipt, task


class NativeQueue(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app.YA_HTTP_LOCK = app.YaRequestGate()
        app.YA_ACTIVE_REQUEST.clear()
        app.YA_ACTIVE_REQUESTS.clear()
        self.store = app.DocumentStore()
        self.context = app.SEARCH_STORE.set(self.store)
        self.original_rows = app.LAST_SEARCH.copy()

    async def asyncTearDown(self):
        current = app.SEARCH_STORE.get()
        if current is not None and current is not self.store:
            current.close(); app.remove_unpublished_store(current)
        self.store.close(); app.remove_unpublished_store(self.store)
        app.SEARCH_STORE.reset(self.context)
        app.LAST_SEARCH.update(self.original_rows)
        app.YA_HTTP_LOCK = asyncio.Lock()

    async def search(self, service, **fields):
        request = app.SearchRequest(date_from='2026-10-12', date_to='2026-10-12', **fields)
        with patch.object(app, 'get_active_profile', return_value={'api_key': TOKEN}), \
             patch.object(app, 'create_http_client', side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(service))):
            return await app.perform_search(request)

    async def test_native_limit_is_four_even_with_many_waiting_jobs(self):
        gate = app.YA_HTTP_LOCK
        gate.configure(4)
        release = asyncio.Event()
        filled = asyncio.Event()
        async def one():
            async with gate:
                if gate.active == 4: filled.set()
                await release.wait()
        jobs = [asyncio.create_task(one()) for _ in range(24)]
        await asyncio.wait_for(filled.wait(), 1)
        self.assertEqual(gate.active, 4)
        self.assertEqual(gate.calls, 4)
        release.set(); await asyncio.gather(*jobs)
        self.assertEqual(gate.peak, 4)
        self.assertEqual(gate.calls, 24)
        self.assertEqual(gate.active, 0)

    async def test_cancel_releases_active_and_waiting_slots(self):
        app.YA_HTTP_LOCK.configure(4)
        entered = asyncio.Event()
        async def one():
            async with app.ya_exchange('/synthetic', 1, 1):
                if app.YA_HTTP_LOCK.active == 4: entered.set()
                await asyncio.Event().wait()
        jobs = [asyncio.create_task(one()) for _ in range(12)]
        await asyncio.wait_for(entered.wait(), 1)
        for job in jobs: job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        self.assertEqual(app.YA_HTTP_LOCK.active, 0)
        self.assertFalse(app.YA_ACTIVE_REQUEST)
        self.assertFalse(app.YA_ACTIVE_REQUESTS)
        async with app.YA_HTTP_LOCK: self.assertEqual(app.YA_HTTP_LOCK.active, 1)

    async def test_busy_falls_back_and_retries_only_failed_task(self):
        calls = []; active = 0; peak = 0; busy_returned = False
        async def service(request):
            nonlocal active, peak, busy_returned
            if request.url.path.endswith('/inn'): return httpx.Response(200, json=['1111111111'])
            body = json.loads(request.content)
            calls.append(body['fiscalDriveNumber'])
            active += 1; peak = max(peak, active)
            try:
                if len(calls) == 2:
                    busy_returned = True
                    return httpx.Response(200, json={'code':3,'desc':'thread is busy'})
                await asyncio.sleep(.01)
                return httpx.Response(200, json={'count':0,'items':[]})
            finally: active -= 1
        numbers = [str(int(FN)+i) for i in range(12)]
        result = await self.search(service, query_conditions=[
            {'type':'fn','completeness':'full','data':n} for n in numbers])
        self.assertTrue(busy_returned)
        self.assertTrue(result['completeness']['full_coverage'])
        self.assertEqual(result['completeness']['successful_queries'], 12)
        self.assertEqual(len(calls), 13)
        self.assertEqual(sum(calls.count(n) > 1 for n in numbers), 1)
        self.assertEqual(result['api_transport']['parallelism'], 1)
        self.assertEqual(result['api_transport']['busy_responses'], 1)
        self.assertLessEqual(peak, 4)

    async def test_permission_refusal_is_not_repeated_or_called_empty(self):
        count = 0
        async def service(request):
            nonlocal count
            if request.url.path.endswith('/inn'): return httpx.Response(200, json=['1111111111'])
            count += 1
            return httpx.Response(200, json={'code':1,'desc':'Error: Нет доступа к данному ФН'})
        result = await self.search(service, fs_number=FN)
        self.assertEqual(count, 1)
        self.assertEqual(result['access_denied_fn_count'], 1)
        self.assertEqual(result['completeness']['failed_queries'], 1)
        self.assertFalse(result['completeness']['full_coverage'])
        self.assertEqual(result['failed_queries'][0]['error_code'], 'access_denied')
        self.assertIn('нет доступа', result['failed_queries'][0]['error'])

    async def test_manual_retry_after_rights_change_can_complete_refused_task(self):
        service = Service()
        refusal = True
        def transport(request):
            if refusal and request.url.path.endswith('/getFiscalReport'):
                return httpx.Response(200, json={'code':1,'desc':'Error: Нет доступа к данному ФН'})
            return service(request)
        first = await self.search(transport, fs_number=FN)
        self.assertFalse(first['completeness']['full_coverage'])
        refusal = False
        with patch.object(app,'get_active_profile',return_value={'api_key':TOKEN}), \
             patch.object(app,'create_http_client',side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(transport))):
            result = await app.retry_last_failed()
        self.assertTrue(result['completeness']['full_coverage'])
        self.assertEqual(result['total_rows'], 3)
        self.assertEqual(result['access_denied_fn_count'], 0)

    async def test_parallel_and_serial_keep_same_reports_raw_and_types(self):
        results = []
        for width in (1, 4):
            result = await self.search(Service(), query_conditions=[
                {'type':'fn','completeness':'full','data':n} for n in (FN,str(int(FN)+1))], ya_api_parallelism=width)
            disk = app.LAST_SEARCH['rows']
            with disk.connect() as connection:
                ids = [r[0] for r in connection.execute('SELECT rid FROM documents')]
            connection.close()
            stored = [disk.detail(rid=rid) for rid in ids]
            rows = sorted((r['fs_number'], r['fd'], r['document_key'],
                json.dumps(r['raw']['document'], sort_keys=True)) for r in stored)
            self.assertTrue(result['completeness']['full_coverage'])
            results.append(rows)
        self.assertEqual(results[0], results[1])
        self.assertEqual(len(results[0]), 6)

    async def test_ui_parameter_has_its_own_bounds(self):
        for value in (0, 3, 32, 200):
            with self.subTest(value=value), self.assertRaises(ValueError):
                app.SearchRequest(date_from='2026-10-12',date_to='2026-10-12',ya_api_parallelism=value)

    async def test_error_body_cannot_leak_token_or_ids(self):
        secret = 'private-api-token-must-not-leak'
        with self.assertRaises(ValueError) as raised:
            app.ya_validate({'code':1,'desc':secret+FN})
        self.assertNotIn(secret,str(raised.exception))
        self.assertNotIn(FN,str(raised.exception))

    async def test_active_status_keeps_other_inflight_request(self):
        app.YA_HTTP_LOCK.configure(4)
        async with app.ya_exchange('/outer',1,1):
            async with app.ya_exchange('/inner',1,1):
                self.assertEqual(len(app.YA_ACTIVE_REQUESTS),2)
            self.assertEqual(app.YA_ACTIVE_REQUEST['endpoint'],'/outer')
        self.assertFalse(app.YA_ACTIVE_REQUEST)

    async def test_reconfigure_restores_auto_only_for_a_new_run(self):
        gate=app.YA_HTTP_LOCK
        gate.configure(4);gate.slow_down()
        self.assertEqual(gate.limit,1)
        gate.configure(2)
        self.assertEqual(gate.limit,2)
        self.assertEqual(gate.busy_events,0)


if __name__ == '__main__': unittest.main()
