"""Actual failing KKT transport path with a documented independent FN source."""
import asyncio
import unittest
from unittest.mock import patch
import httpx
from test_yaofd import app,FN,OLD_FN,RNM,TOKEN,Service

def tp(*numbers):
    return {'count':len(numbers),'trade_points':[{'address':'Старый адрес',
        'fiscalDriverNumber':[number]} for number in numbers]}

class InventoryRecovery(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app.YA_HTTP_LOCK=asyncio.Lock()

    async def inventory(self,service,**options):
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            return await app.collect_fn_inventory(client,TOKEN,**options)

    async def search(self,service,**conditions):
        app.LAST_SEARCH.update(rows=[],failed_tasks=[],meta={})
        request=app.SearchRequest(date_from='2026-10-12',date_to='2026-10-12',**conditions)
        with patch.object(app,'get_active_profile',return_value={'api_key':TOKEN}),\
             patch.object(app,'load_cache',return_value=(None,None)),patch.object(app,'save_cache'),\
             patch.object(app,'create_http_client',side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(service))):
            result=await app.perform_search(request)
        return result

    def failed_kkt_service(self):
        service=Service();calls=[]
        def transport(req):
            calls.append(req.url.path)
            if req.url.path.endswith('/KKT'):raise httpx.ReadTimeout('synthetic no headers',request=req)
            if req.url.path.endswith('/TP'):return httpx.Response(200,json=tp(FN,OLD_FN))
            return service(req)
        return transport,calls

    async def test_primary_read_timeout_recovers_without_calling_v2(self):
        transport,calls=self.failed_kkt_service()
        rows,failures=await self.inventory(transport,prefer_fn_list=False)
        self.assertFalse(failures)
        self.assertEqual(calls,['/ofdapi/v1/KKT','/ofdapi/v1/TP'])
        self.assertEqual({r['fsFactoryNumber'] for r in rows},{FN,OLD_FN})
        self.assertTrue(all(r['kkmRegId']=='' for r in rows))

    async def test_recovered_all_fns_search_reaches_documents_without_fabricated_rnm(self):
        transport,calls=self.failed_kkt_service()
        result=await self.search(transport)
        self.assertEqual(result['total_rows'],6)
        self.assertTrue(result['completeness']['full_coverage'])
        self.assertIsNone(result['kkm_count'])
        self.assertEqual(result['fn_count'],2)
        self.assertEqual(result['catalog_identity'],'fn')
        self.assertNotIn('/ofdapi/v1/KKT',calls)
        self.assertEqual({r['kkm_reg_id'] for r in app.LAST_SEARCH['rows']},{RNM})
        self.assertFalse(any(path.endswith(('/TradePoint','/KKTbyTradePoint')) for path in calls))

    async def test_unknown_catalog_rnm_is_filtered_against_actual_document(self):
        transport,_=self.failed_kkt_service()
        result=await self.search(transport,rnm=RNM)
        self.assertEqual(result['total_rows'],6)
        result=await self.search(transport,rnm='1111111111111111')
        self.assertEqual(result['total_rows'],0)

    async def test_tp_old_address_does_not_hide_matching_actual_document_address(self):
        transport,_=self.failed_kkt_service()
        result=await self.search(transport,address='Адрес документа')
        self.assertEqual(result['total_rows'],6)

    def test_both_documented_field_spellings_and_historical_dedup(self):
        data={'count':2,'trade_points':[
            {'address':'A','fiscalDriveNumber':[FN,OLD_FN]},
            {'address':'B','fiscalDriverNumber':[FN]}]}
        rows=app.ya_tp_fn_rows(data)
        self.assertEqual(len(rows),2)
        self.assertEqual(rows[0]['_yaAddresses'],['A','B'])

    def test_invalid_catalog_is_not_complete_or_silently_truncated(self):
        variants=[{'count':2,'trade_points':[]},{'count':1,'trade_points':[{}]},
            {'count':1,'trade_points':[{'fiscalDriverNumber':[FN,'broken']}]}]
        for value in variants:
            with self.subTest(value=value),self.assertRaises(ValueError):app.ya_tp_fn_rows(value)

    async def test_missing_tp_continues_to_v2_without_per_point_tour(self):
        calls=[]
        def service(req):
            calls.append(req.url.path)
            if '/v1/' in req.url.path:return httpx.Response(404)
            return httpx.Response(200,json={'count':1,'KKT':{FN:[{'kktregid':RNM}]}})
        rows,failures=await self.inventory(service)
        self.assertFalse(failures);self.assertEqual(len(rows),1)
        self.assertEqual(calls,['/ofdapi/v1/TP','/ofdapi/v1/KKT','/ofdapi/v2/KKT'])

    async def test_disagreeing_partial_catalog_is_preserved_with_warning(self):
        def service(req):
            if req.url.path.endswith('/TP'):return httpx.Response(200,json=tp(OLD_FN))
            return httpx.Response(200,json={'count':999,'KKT':{FN:[{'kktregid':RNM}]}})
        rows,failures=await self.inventory(service,prefer_fn_list=False)
        self.assertEqual(rows[0]['fiscalDrives'][0]['fsFactoryNumber'],FN)
        self.assertEqual({d['fsFactoryNumber'] for r in rows for d in r['fiscalDrives']},{FN,OLD_FN})
        self.assertTrue(failures)

    def test_name_enrichment_replaces_placeholder_without_duplicate_fn(self):
        unknown=app.ya_tp_fn_rows(tp(FN))[0];unique={}
        app.ya_merge_kkm(unique,unknown)
        app.ya_merge_kkm(unique,{'kkmRegId':RNM,'kkmInternalName':'Касса',
            'fiscalDrives':[{'fsFactoryNumber':FN}]})
        self.assertEqual(list(unique),[RNM])
        self.assertIn('Старый адрес',unique[RNM]['_yaAddresses'])

    async def test_explicit_fn_still_never_needs_inventory(self):
        transport,calls=self.failed_kkt_service()
        result=await self.search(transport,fs_number=FN)
        self.assertEqual(result['total_rows'],3)
        self.assertFalse(any(path.endswith(('/KKT','/TP')) for path in calls))

if __name__=='__main__':unittest.main()
