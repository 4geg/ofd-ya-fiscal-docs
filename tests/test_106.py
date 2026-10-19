"""Empty paths, bounded adaptation, permission scopes; synthetic fixtures only."""
import asyncio
import json
import unittest
from datetime import datetime, timezone
from unittest.mock import patch
import httpx
from test_yaofd import app, FN, TOKEN, Service, receipt, task


class NativeEfficiency(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app.YA_HTTP_LOCK=app.YaRequestGate()
        self.store=app.DocumentStore()
        self.context=app.SEARCH_STORE.set(self.store)

    async def asyncTearDown(self):
        current=app.SEARCH_STORE.get()
        if current is not None and current is not self.store:
            current.close();app.remove_unpublished_store(current)
        self.store.close();app.remove_unpublished_store(self.store)
        app.SEARCH_STORE.reset(self.context)
        app.LAST_SEARCH.update(rows=[],failed_tasks=[],meta={})
        app.YA_HTTP_LOCK=asyncio.Lock()

    async def page(self, value):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request:
                httpx.Response(200,json=value))) as client:
            return await app.ya_item_stream(client,TOKEN,'/ofdapi/v1/getFiscalReport',{},1)

    async def search(self, service, **fields):
        request=app.SearchRequest(date_from='2026-10-01',date_to='2026-10-17',**fields)
        with patch.object(app,'get_active_profile',return_value={'api_key':TOKEN}), \
             patch.object(app,'create_http_client',side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(service))):
            return await app.perform_search(request)

    async def test_empty_report_uses_no_intermediate_file(self):
        service=lambda request:httpx.Response(200,json={'code':1,'desc':'Error: ФД с такими параметрами не найден'})
        query=task('reports',['registration','reregistration','close'])
        with patch.object(app,'IntermediateBuffer',side_effect=AssertionError('empty response allocated a buffer')):
            async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
                page=await app.get_documents(client,TOKEN,'org','',FN,query['date_from'],query['date_to'],[],task=query,retries=1)
        self.assertIsInstance(page,app.SmallDocumentPage)
        self.assertEqual(list(page.documents()),[])
        self.assertEqual(page.metadata()['api_token_key'],'org')
        page.close()

    async def test_empty_task_skips_storage_thread_and_durable_commit(self):
        service=lambda request:httpx.Response(200,json=['1111111111'] if request.url.path.endswith('/inn') else {'count':0,'items':[]})
        with patch.object(app.DocumentStore,'flush') as flush:
            result=await self.search(service,fs_number=FN)
        self.assertTrue(result['completeness']['full_coverage'])
        flush.assert_not_called()

    async def test_flush_without_writes_does_not_fsync(self):
        with patch.object(app.os,'fsync') as fsync:
            for _ in range(100):self.store.flush()
        fsync.assert_not_called()

    async def test_actual_document_is_durable_before_success(self):
        normalized=app.normalize_result(receipt(),{},task()['candidate'])
        self.store.add(normalized)
        with patch.object(app.os,'fsync',wraps=app.os.fsync) as fsync:
            self.store.flush();self.store.flush()
        self.assertEqual(fsync.call_count,1)
        self.assertEqual(len(self.store.rows()),1)

    async def test_small_response_preserves_unknown_fields_and_wide_ints(self):
        doc=receipt();doc['wide']=90071992547409931234;doc['zero']=0;doc['flag']=False
        page=await self.page({'count':1,'items':[doc],'extra':False})
        try:
            self.assertIsInstance(page,app.SmallDocumentPage)
            self.assertEqual(list(page.documents()),[doc])
            self.assertIs(page.metadata()['extra'],False)
        finally:page.close()

    async def test_large_response_stays_on_disk_and_releases_budget(self):
        doc=receipt();doc['large']='x'*6000
        with patch.object(app.IntermediateBuffer,'_disk_file',autospec=True,wraps=None) as disk:
            # Use the regular implementation; count allocation without replacing its file.
            disk.side_effect=lambda instance:app.tempfile.TemporaryFile(mode='w+b',dir=app.RESULTS_DIR)
            page=await self.page({'count':1,'items':[doc]})
            try:
                self.assertIsInstance(page,app.DocumentStream)
                self.assertEqual(list(page.documents()),[doc])
                self.assertTrue(disk.called)
            finally:page.close()
        self.assertEqual(self.store.memory_budget.used,0)

    async def test_small_validation_failure_does_not_turn_into_empty_success(self):
        for value in ({'count':0},{'count':0,'items':{}},[],{'code':1,'desc':'unknown error'}):
            with self.subTest(value=value),self.assertRaises(ValueError):await self.page(value)

    async def test_response_returned_inside_an_except_remains_readable(self):
        try:raise RuntimeError('outer synthetic exception')
        except RuntimeError:page=await self.page({'count':1,'items':[receipt()]})
        self.assertEqual(len(list(page.documents())),1)
        page.close()

    async def test_one_permission_probe_per_fn_leaves_every_window_unchecked(self):
        calls=[]
        def service(request):
            if request.url.path.endswith('/inn'):return httpx.Response(200,json=['1111111111'])
            calls.append(json.loads(request.content)['fiscalDriveNumber'])
            return httpx.Response(200,json={'code':1,'desc':'Error: Нет доступа к данному ФН'})
        result=await self.search(service,query_conditions=[{'type':'fn','completeness':'full','data':n} for n in (FN,str(int(FN)+1))])
        self.assertEqual(len(calls),2)
        self.assertEqual(result['completeness']['failed_queries'],6)
        self.assertFalse(result['completeness']['full_coverage'])
        self.assertEqual(result['request_failure_count'],0)
        self.assertEqual(len(result['access_denied_groups']),2)
        self.assertTrue(all(len(group['windows'])==3 for group in result['access_denied_groups']))

    async def test_a_document_refusal_does_not_deny_all_windows_of_the_fn(self):
        report_calls=[]
        def service(request):
            if request.url.path.endswith('/inn'):return httpx.Response(200,json=['1111111111'])
            body=json.loads(request.content)
            if request.url.path.endswith('/getFiscalReport'):
                report_calls.append(body['startDate'])
                doc=receipt(int(body['startDate'][-2:]),11)
                doc['dateTime']=int(datetime.fromisoformat(body['startDate']).replace(hour=12,tzinfo=timezone.utc).timestamp())
                return httpx.Response(200,json={'count':1,'items':[doc]})
            if body['fiscalDocumentNumber']==1:return httpx.Response(200,json={'code':1,'desc':'Error: Нет доступа к данному ФД'})
            doc=receipt(body['fiscalDocumentNumber'],11)
            doc['dateTime']=int(datetime(2026,10,body['fiscalDocumentNumber'],12,tzinfo=timezone.utc).timestamp())
            return httpx.Response(200,json={'requestmessage':doc})
        result=await self.search(service,fs_number=FN,document_types=['registration'],load_fns_data=True)
        self.assertEqual(len(report_calls),3)
        self.assertEqual(result['completeness']['failed_queries'],1)
        self.assertEqual(result['total_rows'],2)
        self.assertEqual(result['access_denied_groups'],[])

    async def test_report_permission_refusal_does_not_block_receipts(self):
        service=Service()
        def route(request):
            if request.url.path.endswith('/getFiscalReport'):return httpx.Response(200,json={'code':1,'desc':'Error: Нет доступа к данному ФН'})
            return service(request)
        result=await self.search(route,fs_number=FN,document_types=['registration','ticket'])
        self.assertEqual(result['total_rows'],1)
        self.assertEqual(result['completeness']['failed_queries'],3)

    async def test_auto_grows_only_after_clean_responses_and_never_above_sixteen(self):
        gate=app.YA_HTTP_LOCK;gate.configure(16)
        self.assertEqual(gate.limit,4)
        for _ in range(31):gate.record_success()
        self.assertEqual(gate.limit,4)
        gate.record_success();self.assertEqual(gate.limit,8)
        for _ in range(32):gate.record_success()
        self.assertEqual(gate.limit,16)
        for _ in range(200):gate.record_success()
        self.assertEqual(gate.limit,16)

    async def test_busy_wave_lowers_once_and_does_not_ramp_back_up(self):
        gate=app.YA_HTTP_LOCK;gate.configure(16)
        for _ in range(64):gate.record_success()
        gate.slow_down();self.assertEqual(gate.limit,8)
        for _ in range(4):gate.slow_down()
        self.assertEqual(gate.limit,8)
        for _ in range(100):gate.record_success()
        self.assertEqual(gate.limit,8)
        self.assertEqual(gate.busy_events,5)

    async def test_http_rate_limit_also_reduces_load_and_releases_slot(self):
        gate=app.YA_HTTP_LOCK;gate.configure(16)
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:httpx.Response(429,json={}))) as client:
            with self.assertRaises(httpx.HTTPStatusError):
                await app.ya_item_stream(client,TOKEN,'/synthetic',{},1)
        self.assertEqual(gate.limit,1)
        self.assertEqual(gate.rate_limits,1)
        self.assertEqual(gate.active,0)
        self.assertFalse(app.YA_ACTIVE_REQUEST)

    async def test_cancel_during_backoff_does_not_leak_slots(self):
        gate=app.YA_HTTP_LOCK;gate.configure(16);gate.slow_down()
        async def wait():
            async with gate:pass
        jobs=[asyncio.create_task(wait()) for _ in range(5)]
        await asyncio.sleep(0)
        for job in jobs:job.cancel()
        await asyncio.gather(*jobs,return_exceptions=True)
        self.assertEqual(gate.active,0)
        gate.cooldown_until=0
        async with gate:self.assertEqual(gate.active,1)


if __name__=='__main__':unittest.main()
