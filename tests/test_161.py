"""Receipt-only originals, honest access counts and release configuration."""
import asyncio
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import httpx
from test_yaofd import app, FN, receipt, task
from tools.set_release_repository import configure


class OriginalTypes(unittest.IsolatedAsyncioTestCase):
    async def test_all_report_and_unknown_types_fail_before_profile_or_http(self):
        for key in ['registration','reregistration','close','open_shift','close_shift','unknown',None]:
            row={'document_key':key,'raw':{'document':receipt()}}
            with self.subTest(key=key),patch.object(app,'get_active_profile') as profile,patch.object(app,'create_http_client') as client:
                with self.assertRaisesRegex(ValueError,'только для чеков'):
                    await app.ya_original_link(row)
                profile.assert_not_called();client.assert_not_called()

    def test_receipts_corrections_and_bso_keep_the_original_action(self):
        for key in ['ticket','receipt_correction','bso','bso_correction']:
            app.ya_require_receipt_original({'document_key':key})

    async def test_both_original_routes_reject_saved_reports_without_provider(self):
        with patch.object(app,'document_detail',return_value={'document_key':'registration'}),patch.object(app,'create_http_client') as client:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app.app),base_url='http://test') as local:
                for route in ['/original','/api/document/original']:
                    result=await local.get(route,params={'store_id':'0'*32,'row_id':1})
                    self.assertEqual(result.status_code,400)
                    self.assertIn('локальную карточку',result.json()['detail'])
            client.assert_not_called()


class Completeness(unittest.TestCase):
    def payload(self, failed):
        return app.build_payload(organisation_name='Synthetic',date_from_user='2026-10-12',date_to_user='2026-10-12',used_cache=False,cache_age_minutes=None,kkm_count=2,matched_kkm_count=2,active_count=2,close_candidate_count=0,new_fs_count=0,uncertain_count=0,registration_unverifiable_count=0,rows=[],planned_queries=4,successful_queries=4-len(failed),failed_tasks=failed,catalog_failed_places=[],elapsed_seconds=1,query_filters={})

    def test_two_fns_two_groups_are_four_failed_checks_not_missing_documents(self):
        failed=[]
        for fn in [FN,str(int(FN)+1)]:
            for kind,keys in [('reports',['registration','reregistration','close']),('receipts',['ticket'])]:
                entry=task(kind,keys);entry['candidate']['fs_number']=fn
                failed.append({**entry,'error_code':'access_denied','error_scope':'fn','error':'Synthetic denial'})
        data=self.payload(failed)
        self.assertEqual(data['access_denied_fn_count'],2)
        self.assertEqual(data['access_denied_query_count'],4)
        self.assertEqual(data['request_failure_count'],0)
        self.assertEqual(data['completeness']['failed_queries'],4)
        self.assertFalse(data['completeness']['full_coverage'])
        self.assertEqual([len(g['windows']) for g in data['access_denied_groups']],[2,2])
        self.assertEqual(data['total_rows'],0)

    def test_document_denial_does_not_claim_whole_fn_is_inaccessible(self):
        data=self.payload([{**task(),'error_code':'access_denied','error_scope':'document'}])
        self.assertEqual(data['access_denied_fn_count'],0)
        self.assertEqual(data['access_denied_document_query_count'],1)
        self.assertEqual(data['access_denied_query_count'],1)
        self.assertFalse(data['completeness']['full_coverage'])

    def test_browser_explains_restored_old_result_and_distinguishes_other_failures(self):
        helpers='function failureInfo'+app.HTML.split('function failureInfo',1)[1].split('function updateCompleteness',1)[0]
        checks=r'''
const assert=require('node:assert/strict');
const old={completeness:{failed_queries:4,catalog_failed_places:0},access_denied_fn_count:2,request_failure_count:0,access_denied_groups:[{},{}]};
assert.equal(failureInfo(old).permissionOnly,true);assert.equal(failureInfo(old).fnCount,2);
assert.match(failureExplanation(old),/не пропущенных документов/);
assert.match(failureExplanation(old),/неизвестны/);
const mixed={...old,request_failure_count:1};assert.equal(failureInfo(mixed).permissionOnly,false);assert.match(failureExplanation(mixed),/другими ошибками: 1/);
const doc={completeness:{failed_queries:1},access_denied_fn_count:0,access_denied_query_count:1,request_failure_count:0};assert.match(failureExplanation(doc),/отдельным документам/);
assert.equal(failureInfo({completeness:{failed_queries:0}}).permissionOnly,false);
assert.match(failureExplanation({completeness:{catalog_failed_places:2}}),/каталога: 2/);
'''
        with tempfile.TemporaryDirectory() as tmp:
            file=Path(tmp)/'check.js';file.write_text(helpers+checks,encoding='utf-8')
            subprocess.run(['node',str(file)],check=True,capture_output=True)


class ReleaseRepository(unittest.TestCase):
    def test_embeds_actual_repository_and_is_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);file=root/'version.py';file.write_text('VERSION = "1.6.1"\nRELEASE_REPOSITORY = ""\n',encoding='utf-8')
            configure(root,'Example-Owner/ofd-ya-fiscal-docs');first=file.read_bytes()
            configure(root,'Example-Owner/ofd-ya-fiscal-docs');self.assertEqual(first,file.read_bytes())
            self.assertIn('Example-Owner/ofd-ya-fiscal-docs',file.read_text())

    def test_wrong_project_or_injection_cannot_rewrite_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);file=root/'version.py';file.write_text('RELEASE_REPOSITORY = ""\n')
            for value in ['4geg/1ofd-fiscal-docs','https://github.com/4geg/ofd-ya-fiscal-docs','../ofd-ya-fiscal-docs','bad\nowner/ofd-ya-fiscal-docs','']:
                with self.subTest(value=value),self.assertRaises(ValueError):configure(root,value)
            self.assertEqual(file.read_text(),'RELEASE_REPOSITORY = ""\n')
