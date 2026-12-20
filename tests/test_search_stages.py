import asyncio
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import httpx
from test_yaofd import FN, TOKEN, app, receipt
import config_store


class StageDates(unittest.TestCase):
    def test_calendar_boundaries_and_partial_first_and_last_days(self):
        request = app.SearchRequest(date_from='2026-01-31', date_to='2026-04-04',
                                    time_from='12:30', time_to='18:42', refresh_kkt=True)
        stages = app.split_search_request(request)
        self.assertEqual([(s.date_from, s.date_to, s.time_from, s.time_to, s.refresh_kkt) for s in stages], [
            ('2026-01-31', '2026-03-01', '12:30', '23:59', True),
            ('2026-03-02', '2026-03-31', '00:00', '23:59', False),
            ('2026-04-01', '2026-04-04', '00:00', '18:42', False),
        ])


class IncrementalSearch(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directories = self.enterContext(tempfile.TemporaryDirectory())
        root = Path(directories)
        self.enterContext(patch.multiple(
            app, LAST_RESPONSE=None, LAST_SEARCH={'rows': [], 'failed_tasks': [], 'meta': {}},
            STATE={**app.STATE, 'running': False}, SEARCH_LOCK=asyncio.Lock(),
            ACTIVE_SEARCH_TASK=None, ACTIVE_REQUEST=None, YA_HTTP_LOCK=app.YaRequestGate(),
            RESULTS_DIR=root, SEARCH_STATE_FILE=root / 'search.json',
            HISTORY_STATE_FILE=root / 'history.json', HISTORY_INITIALIZED=True,
            HISTORY_PREVIOUS_STORE_ID=None, HISTORY_LAST_INFO={}, RESULT_WRITERS={},
            get_active_profile=lambda: {'api_key': TOKEN},
            create_http_client=lambda **kwargs: httpx.AsyncClient(transport=httpx.MockTransport(self.native)),
        ))
        self.second_started = asyncio.Event()
        self.release_second = asyncio.Event()
        self.calls = []

    async def native(self, request):
        if request.url.path.endswith('/inn'):
            return httpx.Response(200, json=['1111111111'])
        self.assertTrue(request.url.path.endswith('/getFiscalReport'))
        data = json.loads(request.content)
        self.calls.append(data)
        rows = []
        for day, fd in [('2026-10-01', 10), ('2026-10-31', 11), ('2026-11-30', 12)]:
            if data['startDate'] <= day <= data['endDate']:
                if fd == 11:
                    self.second_started.set()
                    await self.release_second.wait()
                stamp = int(datetime.fromisoformat(day + 'T12:00:00+00:00').timestamp())
                rows.append({**receipt(fd, 11), 'dateTime': stamp})
        return httpx.Response(200, json={'count': len(rows), 'items': rows})

    async def start_query(self):
        request = app.SearchRequest(date_from='2026-10-01', date_to='2026-11-30',
                                    fs_number=FN, document_types=['reregistration'])
        start = await app.search(request)
        job = app.ACTIVE_SEARCH_TASK
        self.addAsyncCleanup(self.stop_if_running, job)
        await asyncio.wait_for(self.second_started.wait(), timeout=6)
        return start['batch']['id'], job

    async def stop_if_running(self, job):
        if not job.done():
            await app.stop_search()
            await asyncio.wait_for(job, timeout=6)

    async def test_publish_first_stage_during_second_then_skip_third(self):
        batch_id, job = await self.start_query()
        first = await app.session()
        self.assertTrue(first['status']['running'])
        self.assertEqual(first['result']['total_rows'], 1)
        self.assertFalse(first['result']['completeness']['full_coverage'])
        row_id = next(iter(app.LAST_SEARCH['rows']))['row_id']
        self.assertEqual(str((await app.document_detail(first['result']['store_id'], row_id=row_id))['fd']), '10')
        await app.skip_search_stage(batch_id, 3)
        self.release_second.set()
        await asyncio.wait_for(job, timeout=6)
        final = (await app.session())['result']
        self.assertEqual(final['total_rows'], 2)
        self.assertEqual([s['phase'] for s in final['batch']['stages']], ['completed', 'completed', 'skipped'])
        self.assertFalse(final['completeness']['full_coverage'])
        self.assertEqual(final['period']['to'], '2026-11-30')
        self.assertFalse(any(call['startDate'] >= '2026-11-30' for call in self.calls))
        old_row = await app.document_detail(final['store_id'], row_id=row_id)
        self.assertEqual(str(old_row['fd']), '10')
        self.assertEqual(app.LAST_SEARCH['rows'].counts(), {old_row['type']: 2})

    async def test_stop_active_stage_keeps_first_at_restart(self):
        batch_id, job = await self.start_query()
        with self.assertRaises(app.HTTPException) as error:
            await app.skip_search_stage(batch_id, 2)
        self.assertEqual(error.exception.status_code, 409)
        self.assertTrue((await app.stop_search())['stopping'])
        await asyncio.wait_for(job, timeout=6)
        app.LAST_RESPONSE = None
        app.load_saved_search_state()
        final = (await app.session())['result']
        self.assertEqual(final['total_rows'], 1)
        self.assertEqual([s['phase'] for s in final['batch']['stages']], ['completed', 'cancelled', 'cancelled'])


class ThemePersistence(unittest.TestCase):
    def test_saved_theme_survives_reload_and_other_preferences(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.multiple(config_store, RUNTIME_SETTINGS_FILE=Path(directory) / 'runtime_settings.json',
                                _RUNTIME_SETTINGS=None, _SETTINGS_LISTENERS=[]):
                self.assertEqual(app.read_theme(), {'theme': 'light'})
                app.save_theme(app.ThemeRequest(theme='dark'))
                config_store.set_runtime_setting('load_profile', 'economy')
                config_store._RUNTIME_SETTINGS = None
                self.assertEqual(app.read_theme(), {'theme': 'dark'})
                self.assertIn('data-theme="dark"', asyncio.run(app.index()))
                self.assertEqual(config_store.get_runtime_settings()['load_profile'], 'economy')
