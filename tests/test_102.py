"""Native workflows and failure/timeout regressions; no production credentials."""
import asyncio
import json
import time
import unittest
from unittest.mock import patch
import httpx
from fastapi.testclient import TestClient
from test_yaofd import app, Service, TOKEN, FN, OLD_FN, RNM, receipt, task


class NativeWorkflow(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app.YA_HTTP_LOCK=asyncio.Lock()
        app.YA_ACTIVE_REQUEST.clear()
        self.store=app.DocumentStore()
        self.context=app.SEARCH_STORE.set(self.store)

    async def asyncTearDown(self):
        active=app.SEARCH_STORE.get()
        if active is not self.store and active is not None:
            active.close();app.remove_unpublished_store(active)
        self.store.close();app.remove_unpublished_store(self.store)
        app.SEARCH_STORE.reset(self.context)
        app.LAST_SEARCH.update(rows=[],failed_tasks=[],meta={})

    async def search(self,service,**fields):
        request=app.SearchRequest(date_from='2026-10-12',date_to='2026-10-12',**fields)
        with patch.object(app,'get_active_profile',return_value={'api_key':TOKEN}),\
             patch.object(app,'load_cache',return_value=(None,None)),\
             patch.object(app,'save_cache'),\
             patch.object(app,'create_http_client',side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(service))):
            return await app.perform_search(request)

    async def fetch(self,service,query):
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            return await app.get_documents(client,TOKEN,'org',RNM,FN,query['date_from'],
                query['date_to'],query['transaction_types'],task=query,retries=1)

    async def test_all_fns_search_never_tours_cabinet_by_default(self):
        service=Service()
        result=await self.search(service)
        paths=[call[0] for call in service.calls]
        self.assertEqual(sum(path.endswith('/KKT') for path in paths),1)
        self.assertIn('/ofdapi/v1/KKT',paths)
        self.assertFalse(any(path.endswith(('/TradePoint','/KKTbyTradePoint')) for path in paths))
        self.assertEqual(result['total_rows'],6)
        self.assertFalse(any(path.endswith('/getFiscalDoc') for path in paths))
        self.assertTrue(result['completeness']['full_coverage'])

    async def test_known_fn_search_bypasses_inventory_and_uses_document_rnm(self):
        service=Service()
        result=await self.search(service,fs_number=FN)
        self.assertEqual(result['total_rows'],3)
        self.assertFalse(any(call[0].endswith(('/KKT','/TradePoint','/KKTbyTradePoint')) for call in service.calls))
        self.assertEqual({r['kkm_reg_id'] for r in app.LAST_SEARCH['rows']},{RNM})

    async def test_known_fn_with_wrong_rnm_is_not_fabricated_as_match(self):
        result=await self.search(Service(),fs_number=FN,rnm='1111111111111111')
        self.assertEqual(result['total_rows'],0)

    async def test_full_typed_fns_are_direct_targets(self):
        request=app.SearchRequest(date_from='2026-10-12',date_to='2026-10-12',query_conditions=[
            {'type':'fn','completeness':'full','data':FN}, {'type':'fn','completeness':'full','data':OLD_FN}])
        self.assertEqual(app.ya_exact_fns(request),sorted([FN,OLD_FN]))
        request.query_terms=['123']
        self.assertIsNone(app.ya_exact_fns(request))

    async def test_factory_number_filter_is_applied_to_fiscal_document(self):
        service=Service()
        # Inventory doesn't have kktNumber; actual fiscal documents supply it.
        base=service.__call__
        def transport(req):
            response=base(req)
            if req.url.path.endswith('/getFiscalDoc'):
                data=response.json();data['requestmessage']['kktNumber']='0000022'
                return httpx.Response(200,json=data)
            return response
        result=await self.search(transport,kkt_factory_number='0000022')
        self.assertEqual(result['total_rows'],6)

    async def test_optional_cabinet_names_are_still_supported(self):
        service=Service()
        result=await self.search(service,load_kkt_names=True)
        self.assertEqual(result['total_rows'],6)
        self.assertTrue(any(call[0].endswith('/TradePoint') for call in service.calls))
        self.assertEqual({r['kkm_internal_name'] for r in app.LAST_SEARCH['rows']},{'Касса 1'})

    async def test_explicit_full_mode_preserves_batch_fns_and_raw_envelopes(self):
        service=Service();result=await self.search(service,load_fns_data=True)
        self.assertEqual(result['total_rows'],6)
        self.assertTrue(all(row['full_service_data'] for row in app.LAST_SEARCH['rows']))
        self.assertEqual({row['fns_status'] for row in app.LAST_SEARCH['rows']},{-101})
        self.assertEqual(sum(call[0].endswith('/getFiscalDoc') for call in service.calls),6)

    async def test_legacy_full_row_is_recognized_without_new_service_flag(self):
        from test_yaofd import envelope
        row=app.normalize_result(envelope(receipt()),{},task()['candidate'])
        row.pop('full_service_data')
        self.store.add(row);self.store.flush()
        compact=next(iter(self.store.rows()))
        result=await app.document_detail(self.store.store_id,row_id=compact['row_id'])
        self.assertTrue(result['full_service_data'])

    async def test_documented_no_reports_is_one_empty_request(self):
        calls=[]
        def transport(req):
            calls.append(req)
            return httpx.Response(200,json={'code':1,'desc':'Error: ФД с такими параметрами не\n найден'})
        query=task('reports',['registration','reregistration','close'])
        data=await self.fetch(transport,query)
        try:
            self.assertEqual(list(data.documents()),[])
        finally:data.close()
        self.assertEqual(len(calls),1)
        self.assertNotIn('fiscalDocType',json.loads(calls[0].content))

    async def test_access_denial_is_not_an_empty_report_result(self):
        query=task('reports',['registration','reregistration','close'])
        with self.assertRaises(ValueError):
            await self.fetch(lambda req:httpx.Response(200,json={'code':1,'desc':'Error: Нет доступа к данному ФД'}),query)
        self.assertFalse(app.ya_empty_report_response({'code':1,'desc':'Error: ФД с такими параметрами не найден'},'/ofdapi/v2/getFiscalDoc'))

    async def test_nonempty_combined_probe_retains_explicit_types_and_raw(self):
        service=Service()
        query=task('reports',['registration','reregistration','close'])
        data=await self.fetch(service,query)
        try:
            docs=list(data.documents());metadata=data.metadata()
            rows=[app.normalize_result(doc,metadata,query['candidate']) for doc in docs]
        finally:data.close()
        self.assertEqual({r['document_key'] for r in rows},{'registration','reregistration','close'})
        self.assertEqual(len(docs),3)
        self.assertTrue(all(doc['requestmessage']['code']==11 for doc in docs))
        self.assertEqual(sum(call[0].endswith('/getFiscalReport') for call in service.calls),4)
        self.assertEqual(sum(call[0].endswith('/getFiscalDoc') for call in service.calls),3)
        self.assertEqual(rows[0]['raw']['document'],docs[0])

    async def test_count_can_describe_one_kkt_with_multiple_historical_fns(self):
        rows,warning=app.ya_catalog_rows({'count':1,'KKT':{
            FN:[{'kktregid':RNM,'address':'A'}],OLD_FN:[{'kktregid':RNM,'address':'B'}]}})
        self.assertIsNone(warning)
        self.assertEqual({d['fsFactoryNumber'] for d in rows[0]['fiscalDrives']},{FN,OLD_FN})

    async def test_inventory_fallback_is_bounded_to_three_distinct_methods(self):
        calls=[]
        async def transport(req):
            calls.append(req.url.path)
            if '/v1/' in req.url.path:
                # Deadline behavior has separate tests; a 30 ms successful
                # fallback budget was flaky during Windows thread startup.
                raise app.YaRequestTimeout('Synthetic primary-method deadline')
            return httpx.Response(200,json={'count':1,'KKT':{FN:[{'kktregid':RNM,'address':'A'}]}})
        async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
            rows,failures=await app.collect_fn_inventory(client,TOKEN)
        self.assertFalse(failures);self.assertEqual(len(rows),1)
        self.assertEqual(calls,['/ofdapi/v1/TP','/ofdapi/v1/KKT','/ofdapi/v2/KKT'])

    async def test_two_silent_inventory_methods_finish_with_explicit_error(self):
        calls=[]
        async def transport(req):
            calls.append(req.url.path);await asyncio.sleep(.2)
            return httpx.Response(200,json={})
        started=time.monotonic()
        with patch.object(app,'YA_RESPONSE_TIMEOUT',.025):
            async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
                with self.assertRaisesRegex(ValueError,'Документы не запрашивались'):
                    await app.collect_fn_inventory(client,TOKEN)
        self.assertLess(time.monotonic()-started,.5)
        self.assertEqual(len(calls),3)
        self.assertFalse(app.YA_HTTP_LOCK.locked());self.assertFalse(app.YA_ACTIVE_REQUEST)

    async def test_status_exposes_elapsed_wait_without_token(self):
        async def transport(req):
            await asyncio.sleep(.2);return httpx.Response(200,json=['7728699517'])
        async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
            job=asyncio.create_task(app.ya_request(client,TOKEN,'/ofdapi/v1/inn',{},retries=1))
            await asyncio.sleep(.1)
            state=await app.status()
            self.assertEqual(state['api_wait']['endpoint'],'/ofdapi/v1/inn')
            self.assertGreater(state['api_wait']['elapsed'],0)
            self.assertNotIn(TOKEN,json.dumps(state))
            await job
        self.assertIsNone((await app.status())['api_wait'])

    async def test_slow_dripping_body_has_total_deadline_and_releases_slot(self):
        class Drip(httpx.AsyncByteStream):
            closed=False
            async def __aiter__(self):
                yield b'{"items":['
                for _ in range(100):
                    await asyncio.sleep(.005);yield b' '
                yield b']}'
            async def aclose(self):self.closed=True
        stream=Drip()
        with patch.object(app,'YA_RESPONSE_TIMEOUT',.03):
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req:httpx.Response(200,stream=stream))) as client:
                with self.assertRaises(app.YaRequestTimeout):
                    await app.ya_item_stream(client,TOKEN,'/ofdapi/v1/getFiscalReport',{},1)
        self.assertTrue(stream.closed)
        self.assertFalse(app.YA_HTTP_LOCK.locked());self.assertFalse(app.YA_ACTIVE_REQUEST)

    async def test_cancel_native_request_releases_slot(self):
        async def transport(req):
            await asyncio.sleep(10)
        async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as client:
            job=asyncio.create_task(app.ya_request(client,TOKEN,'/ofdapi/v1/KKT',{},retries=1))
            await asyncio.sleep(.01);job.cancel()
            with self.assertRaises(asyncio.CancelledError):await job
        self.assertFalse(app.YA_HTTP_LOCK.locked());self.assertFalse(app.YA_ACTIVE_REQUEST)

    async def test_recovery_has_no_nested_retries(self):
        batches=[]
        async def batch(client,token,org,tasks,**kwargs):
            batches.append(kwargs['retries']);return self.store.rows(),tasks,0
        async with httpx.AsyncClient() as client:
            with patch.object(app,'execute_task_batch',side_effect=batch):
                await app.execute_tasks_with_recovery(client,TOKEN,'org',[task()],primary_concurrency=120)
        self.assertEqual(batches,[1,1,1])

    async def test_manual_fn_term_does_not_match_other_historical_fn_rows(self):
        kkm={'kkmRegId':RNM,'fiscalDrives':[{'fsFactoryNumber':FN},{'fsFactoryNumber':OLD_FN}]}
        request=app.SearchRequest(date_from='2026-10-12',date_to='2026-10-12',query_terms=[FN])
        self.assertFalse(app.matches_query_chips(kkm,request,fs_number=OLD_FN,row={'fd':1}))

    async def test_fast_receipts_do_not_fan_out_to_one_full_request_per_document(self):
        service=Service(3001);query=task();query['load_fns_data']=False
        data=await self.fetch(service,query)
        try:
            documents=list(data.documents())
            self.assertEqual(len(documents),3001)
            self.assertEqual(documents[-1]['fiscalDocumentNumber'],3001)
        finally:data.close()
        self.assertEqual(len(service.calls),4) # count, two list pages, count
        self.assertFalse(any(call[0].endswith('/getFiscalDoc') for call in service.calls))

    async def test_fns_filter_automatically_loads_service_data_in_fast_mode(self):
        service=Service();query=task();query['load_fns_data']=False
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            data=await app.get_documents(client,TOKEN,'org',RNM,FN,query['date_from'],
                query['date_to'],query['transaction_types'],task=query,retries=1,irkkt_statuses=['FNS_ERROR'])
        try:
            self.assertEqual(len(list(data.documents())),1)
        finally:data.close()
        self.assertTrue(any(call[0].endswith('/getFiscalDoc') for call in service.calls))

    async def test_not_loaded_fns_is_not_presented_as_absent_response(self):
        row=app.normalize_result(receipt(),{},task()['candidate'])
        self.assertFalse(row['full_service_data'])
        self.assertEqual(row['fns_status'],'Не загружены')

    async def test_card_fetches_one_full_envelope_and_retains_wide_json(self):
        service=Service();await self.search(service,fs_number=FN)
        rows=app.LAST_SEARCH['rows'];row=next(iter(rows))
        before=len(service.calls)
        with patch.object(app,'get_active_profile',return_value={'api_key':TOKEN}),\
             patch.object(app,'create_http_client',side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(service))):
            result=await app.document_detail(rows.store_id,row_id=row['row_id'],enrich=True)
        self.assertIn('requestmessage',result['raw']['document'])
        self.assertTrue(result['full_service_data'])
        self.assertEqual(len(service.calls)-before,1)

    async def test_card_with_different_token_keeps_saved_fields_without_native_request(self):
        await self.search(Service(),fs_number=FN)
        rows=app.LAST_SEARCH['rows'];row=next(iter(rows))
        with patch.object(app,'get_active_profile',return_value={'api_key':'another-offline-token'}),\
             patch.object(app,'create_http_client') as factory:
            result=await app.document_detail(rows.store_id,row_id=row['row_id'],enrich=True)
        factory.assert_not_called()
        self.assertIn('тот же API-токен',result['detail_warning'])
        self.assertIn('fiscalDriveNumber',result['raw']['document'])

    async def test_background_stop_ends_waiting_inventory_and_keeps_previous_result(self):
        gate=asyncio.Event()
        async def transport(req):
            if req.url.path.endswith('/inn'):
                return httpx.Response(200,json=['7728699517'])
            gate.set();await asyncio.sleep(10)
        request=app.SearchRequest(date_from='2026-10-12',date_to='2026-10-12')
        prior={'sentinel':'previous result'}
        old_lock=app.SEARCH_LOCK;app.SEARCH_LOCK=asyncio.Lock()
        old_result=app.LAST_RESPONSE;app.LAST_RESPONSE=prior
        with patch.object(app,'get_active_profile',return_value={'api_key':TOKEN}),\
             patch.object(app,'load_cache',return_value=(None,None)),\
             patch.object(app,'create_http_client',side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(transport))):
            job=asyncio.create_task(app._run_search_background(request))
            app.ACTIVE_SEARCH_TASK=job
            try:
                await asyncio.wait_for(gate.wait(),1)
                response=await app.stop_search()
                self.assertTrue(response['stopping'])
                await asyncio.wait_for(job,1)
                self.assertFalse(app.STATE['running'])
                self.assertEqual(app.STATE['stage'],'Остановлено')
                self.assertIs(app.LAST_RESPONSE,prior)
                self.assertFalse(app.YA_HTTP_LOCK.locked())
            finally:
                if not job.done():job.cancel();await job
                app.SEARCH_LOCK=old_lock;app.LAST_RESPONSE=old_result
