"""Regressions found while comparing 1.0.0 with provider PDF and public API UI."""
import asyncio
import json
import unittest
from unittest.mock import patch
import httpx
from fastapi.testclient import TestClient
from test_yaofd import app, TOKEN, FN, receipt, envelope, task


class TokenAndTransport(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app.YA_HTTP_LOCK = asyncio.Lock()

    def test_token_has_no_fixed_length_or_jwt_segment_requirement(self):
        for token in ['a'*44+'.'+'b'*43, 'a.b.c', 'a'*300, 'a'*4096, TOKEN]:
            self.assertEqual(app.normalize_api_token(token), token)
        self.assertEqual(app.normalize_api_token(' \n'+TOKEN+'\t '), TOKEN)

    def test_token_rejects_header_prefix_internal_whitespace_and_unicode(self):
        for token in ['', 'Bearer '+TOKEN, 'Ofdapitoken: '+TOKEN, 'ab cd', 'ab\ncd', 'абв', 'a\x00b']:
            with self.assertRaises(ValueError):
                app.normalize_api_token(token)

    async def test_invalid_jwt_in_http_200_is_safe_auth_error(self):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(
                200, json={'code':1,'desc':'Error: invalid JWT-token '+TOKEN}))) as client:
            with self.assertRaises(app.YaAuthError) as caught:
                await app.authenticate_api_key(client,TOKEN)
        self.assertNotIn(TOKEN,str(caught.exception))

    async def test_full_document_post_has_json_identifiers_and_no_query(self):
        def service(req):
            self.assertEqual(req.url.path,'/ofdapi/v2/getFiscalDoc')
            self.assertEqual(req.method,'POST')
            self.assertFalse(req.url.query)
            self.assertEqual(req.headers['Ofdapitoken'],TOKEN)
            self.assertNotIn('authorization',req.headers)
            self.assertEqual(json.loads(req.content),{'fiscalDriveNumber':FN,
                'fiscalDocumentNumber':1,'fiscalSign':'1234568'})
            return httpx.Response(200,json=envelope(receipt()))
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            doc=await app.ya_full_document(client,TOKEN,FN,receipt(),1)
        self.assertEqual(doc['requestmessage']['fiscalDocumentNumber'],1)

    async def test_full_document_identity_mismatch_is_failure(self):
        doc=receipt();doc['fiscalDriveNumber']='1234567890123456'
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req:
                httpx.Response(200,json=envelope(doc)))) as client:
            with self.assertRaisesRegex(ValueError,'идентификаторы'):
                await app.ya_full_document(client,TOKEN,FN,receipt(),1)

    async def test_native_requests_do_not_overlap(self):
        pending=0;peak=0
        async def service(req):
            nonlocal pending,peak
            pending+=1;peak=max(peak,pending)
            await asyncio.sleep(.01)
            pending-=1
            return httpx.Response(200,json=['7728699517'])
        async with httpx.AsyncClient(transport=httpx.MockTransport(service)) as client:
            await asyncio.gather(*(app.ya_request(client,TOKEN,'/ofdapi/v1/inn',{}) for _ in range(5)))
        self.assertEqual(peak,1)

    def test_reject_bad_input_before_any_network_call(self):
        with patch.object(app,'create_http_client') as factory,TestClient(app.app) as client:
            response=client.post('/api/keys/add',json={'api_key':'Bearer '+TOKEN})
        self.assertEqual(response.status_code,400)
        factory.assert_not_called()

    def test_save_checks_inns_once_and_retains_all_delegations(self):
        calls=[]
        def service(req):
            calls.append(req)
            self.assertEqual(req.url.path,'/ofdapi/v1/inn')
            self.assertEqual(json.loads(req.content),{})
            return httpx.Response(200,json=['7728699517','2222222222'])
        profile={'id':'test','name':'test','active':True,'last4':'oken'}
        with patch.object(app,'create_http_client',side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(service))),\
             patch.object(app,'add_or_select_profile',return_value=profile) as save,\
             patch.object(app,'list_profiles',return_value={'profiles':[profile]}),\
             TestClient(app.app) as client:
            response=client.post('/api/keys/add',json={'api_key':' '+TOKEN+' '})
        self.assertEqual(response.status_code,200)
        self.assertEqual(len(calls),1)
        self.assertEqual(save.call_args.args[0],TOKEN)
        self.assertIn('2222222222',save.call_args.args[1])

    def test_invalid_jwt_message_is_shown_without_provider_body(self):
        with patch.object(app,'create_http_client',side_effect=lambda **kw:
                httpx.AsyncClient(transport=httpx.MockTransport(lambda req:httpx.Response(200,
                json={'code':1,'desc':'Error: invalid JWT-token '+TOKEN})))),TestClient(app.app) as client:
            response=client.post('/api/keys/add',json={'api_key':TOKEN})
        self.assertEqual(response.status_code,400)
        self.assertIn('Профиль',response.json()['detail'])
        self.assertNotIn(TOKEN,response.text)

    def test_raw_view_and_copy_preserve_wide_native_integer(self):
        store=app.DocumentStore()
        raw=envelope(receipt());raw['meta']['fsId']=9999078900007903
        try:
            store.add(app.normalize_result(raw,{},task()['candidate']));store.close()
            compact=next(iter(store.rows()))
            with TestClient(app.app) as client:
                data=client.get('/api/document',params={'store_id':store.store_id,
                    'row_id':compact['row_id']}).json()
            self.assertEqual(json.loads(data['raw_json'])['document']['meta']['fsId'],9999078900007903)
            self.assertEqual(data['raw_display']['document']['meta']['fsId'],'9999078900007903')
            self.assertIs(data['raw_display']['document']['meta']['flcError'],False)
        finally:
            store.close();app.remove_unpublished_store(store)
