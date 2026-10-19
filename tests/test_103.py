"""Provider-original links and coexistence boundaries; synthetic fiscal data only."""
import asyncio
import hashlib
import json
import socket
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient
from test_yaofd import app, TOKEN, FN, receipt, task


class OriginalLinks(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app.YA_HTTP_LOCK=asyncio.Lock()
        self.row=app.normalize_result(receipt(),{'api_token_key':hashlib.sha256(TOKEN.encode()).hexdigest()},task()['candidate'])

    async def resolve(self, response, token=TOKEN):
        self.calls=[]
        async def service(request):
            self.calls.append(request)
            if callable(response):return await response(request)
            return httpx.Response(200,json=response)
        with patch.object(app,'get_active_profile',return_value={'api_key':token}),\
             patch.object(app,'create_http_client',side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(service))):
            return await app.ya_original_link(self.row)

    async def test_v2_post_uses_saved_fiscal_identity_and_returns_opaque_url(self):
        url='https://ofd-ya.ru/k?Synthetic_Original-12'
        result=await self.resolve({'link':url,'fiscalDocument':receipt()})
        self.assertEqual(result,url)
        self.assertEqual(len(self.calls),1)
        request=self.calls[0]
        self.assertEqual(request.url.path,'/ofdapi/v2/getChequeLink')
        self.assertEqual(request.method,'POST')
        self.assertEqual(request.headers['Ofdapitoken'],TOKEN)
        self.assertNotIn('Authorization',request.headers)
        self.assertEqual(json.loads(request.content),{'fiscalDriveNumber':FN,
            'fiscalDocumentNumber':1,'fiscalSign':'1234568'})
        self.assertFalse(request.url.query)
        self.assertNotIn('=',result)

    async def test_wrong_selected_profile_never_calls_provider(self):
        with self.assertRaisesRegex(ValueError,'тот же API-токен'):
            await self.resolve({},token='different-profile-token')
        self.assertEqual(self.calls,[])

    async def test_missing_profile_never_calls_provider(self):
        with patch.object(app,'get_active_profile',return_value=None),patch.object(app,'create_http_client') as factory:
            with self.assertRaisesRegex(ValueError,'выберите API-токен'):
                await app.ya_original_link(self.row)
        factory.assert_not_called()

    async def test_missing_provenance_does_not_guess_an_account(self):
        self.row['raw']['responseMeta'].pop('api_token_key')
        with self.assertRaises(ValueError):await self.resolve({})
        self.assertEqual(self.calls,[])

    async def test_returned_fiscal_identity_must_match_all_three_fields(self):
        for key in ('fiscalDriveNumber','fiscalDocumentNumber','fiscalSign'):
            fiscal=receipt();fiscal[key]=999
            with self.subTest(key=key),self.assertRaisesRegex(ValueError,'идентификаторы'):
                await self.resolve({'link':'https://ofd-ya.ru/r?Synthetic12','fiscalDocument':fiscal})

    async def test_returned_date_must_match(self):
        fiscal=receipt();fiscal['dateTime']+=60
        with self.assertRaisesRegex(ValueError,'Дата оригинала'):
            await self.resolve({'link':'https://ofd-ya.ru/r?Synthetic12','fiscalDocument':fiscal})

    async def test_invalid_saved_identifiers_fail_before_http(self):
        self.row['raw']['document']['fiscalDriveNumber']='123'
        with self.assertRaisesRegex(ValueError,'корректные ФН'):
            await self.resolve({})
        self.assertEqual(self.calls,[])

    async def test_provider_not_found_is_an_error(self):
        with self.assertRaisesRegex(ValueError,'не нашёл электронный оригинал'):
            await self.resolve({'code':0,'desc':'Cheque is not found'})
        self.assertEqual(len(self.calls),1)

    async def test_silent_provider_has_a_deadline_without_retries(self):
        async def silent(request):
            await asyncio.sleep(.2)
            return httpx.Response(200,json={})
        with patch.object(app,'YA_RESPONSE_TIMEOUT',.02):
            with self.assertRaisesRegex(ValueError,'не успел'):
                await self.resolve(silent)
        self.assertEqual(len(self.calls),1)
        self.assertFalse(app.YA_HTTP_LOCK.locked())

    async def test_waiting_for_search_slot_is_also_bounded(self):
        await app.YA_HTTP_LOCK.acquire()
        try:
            with patch.object(app,'YA_RESPONSE_TIMEOUT',.01):
                with self.assertRaisesRegex(ValueError,'не успел'):
                    await self.resolve({})
            self.assertEqual(self.calls,[])
            self.assertTrue(app.YA_HTTP_LOCK.locked())
        finally:app.YA_HTTP_LOCK.release()

    def test_urls_allow_only_provider_electronic_document_forms(self):
        for good in ['https://ofd-ya.ru/k?Synthetic_Original-12','https://ofd-ya.ru/r?Synthetic12',
                     'https://www.ofd-ya.ru/r?Synthetic12==']:
            self.assertEqual(app.ya_receipt_url(good),good)
        for bad in [None,'http://ofd-ya.ru/k?Synthetic12','https://ofd-ya.ru.evil.test/k?Synthetic12',
                    'https://ofd-ya.ru@evil.test/k?Synthetic12','https://ofd-ya.ru:443/k?Synthetic12',
                    'https://ofd-ya.ru/redirect?Synthetic12','https://ofd-ya.ru/k?url=https://evil.test',
                    'https://ofd-ya.ru/k?Synthetic12#fragment','https://ofd-ya.ru/k?Synthetic12\n',
                    'javascript:alert(1)','//ofd-ya.ru/k?Synthetic12']:
            with self.subTest(bad=bad),self.assertRaises(ValueError):app.ya_receipt_url(bad)

    async def test_resolver_uses_stored_row_and_does_not_change_raw(self):
        before=json.dumps(self.row,sort_keys=True)
        with patch.object(app,'document_detail',return_value=self.row) as detail,\
             patch.object(app,'ya_original_link',return_value='https://ofd-ya.ru/k?Synthetic12'):
            response=await app.original_document_link('synthetic-store',7)
        detail.assert_awaited_once_with('synthetic-store',row_id=7)
        self.assertEqual(response,{'url':'https://ofd-ya.ru/k?Synthetic12'})
        self.assertEqual(json.dumps(self.row,sort_keys=True),before)

    async def test_new_tab_page_is_immediate_and_does_no_http_itself(self):
        with patch.object(app,'create_http_client') as factory, patch.object(app,'document_detail',return_value=self.row):
            response=await app.original_document_page('</script>',3)
        factory.assert_not_called()
        html=response.body.decode()
        self.assertIn('Получаем ссылку',html)
        self.assertIn('store_id=%3C%2Fscript%3E',html)
        self.assertNotIn(TOKEN,html)
        self.assertEqual(response.headers['referrer-policy'],'no-referrer')
        self.assertEqual(response.headers['cache-control'],'no-store')

    async def test_http_endpoint_reports_expired_results_without_provider_call(self):
        with patch.object(app,'ya_original_link') as provider:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app.app),base_url='http://test') as client:
                response=await client.get('/api/document/original',params={'store_id':'0'*32,'row_id':1})
        self.assertEqual(response.status_code,404)
        provider.assert_not_called()

    async def test_http_endpoint_turns_provider_error_into_readable_failure(self):
        with patch.object(app,'document_detail',return_value=self.row),\
             patch.object(app,'ya_original_link',side_effect=ValueError('ОФД-Я не нашёл оригинал')):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app.app),base_url='http://test') as client:
                response=await client.get('/api/document/original',params={'store_id':'0'*32,'row_id':1})
        self.assertEqual(response.status_code,400)
        self.assertIn('не нашёл',response.json()['detail'])


class Coexistence(unittest.TestCase):
    def test_owned_ports_data_and_browser_state_are_separate(self):
        import main,version,config_store
        self.assertEqual(version.APP_NAME,'ofd-ya-fiscal-docs')
        self.assertEqual(config_store.APP_DATA_DIR.name,'YaOFD_Fiscal_Docs')
        self.assertGreaterEqual(version.PORT,4804)
        self.assertNotIn("'ofdResultHidden'",app.HTML)
        self.assertIn("'yaofd:resultHidden'",app.HTML)
        chosen=main.choose_port(preferred=4784)
        try:self.assertIn(chosen,range(version.PORT,version.PORT+20))
        finally:main.SERVER_SOCKET.close();main.SERVER_SOCKET=None

    def test_occupied_yaofd_port_is_preserved_and_next_is_reserved(self):
        import main,version
        reserved=socket.socket();reserved.bind((version.HOST,0));reserved.listen()
        test_port=reserved.getsockname()[1]
        if test_port>65515:
            reserved.close();self.skipTest('OS selected a port without room for a 20-port test range')
        try:
            with patch.object(main,'PORT',test_port):
                chosen=main.choose_port()
                self.assertNotEqual(chosen,test_port)
                self.assertIn(chosen,range(test_port,test_port+20))
                self.assertTrue(main.SERVER_SOCKET)
        finally:
            reserved.close()
            if main.SERVER_SOCKET:main.SERVER_SOCKET.close();main.SERVER_SOCKET=None

    def test_other_provider_health_cannot_be_reused_as_own_instance(self):
        import main
        class Reply:
            status=200
            def __enter__(self):return self
            def __exit__(self,*args):pass
            def read(self):return b'{"ok":true,"app":"1OFD Fiscal Docs","instance_id":"test"}'
        with patch.object(main.urllib.request,'urlopen',return_value=Reply()):
            self.assertFalse(main.is_server_ready('http://127.0.0.1:4784'))

    def test_generic_nearby_icon_is_not_used_by_yaofd(self):
        import main
        with patch.object(main.Image,'open',wraps=main.Image.open) as opened:
            main.create_tray_image()
        self.assertEqual(Path(opened.call_args.args[0]).parent,main.APP_DATA_DIR/'resources')


if __name__=='__main__':unittest.main()
