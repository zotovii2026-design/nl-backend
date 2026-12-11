"""Behavior tests, run directly without pytest fixtures or production writes."""
import asyncio
import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

path = Path(__file__).resolve().parents[1] / 'services/ozon_catalog.py'
spec = importlib.util.spec_from_file_location('ozon_catalog_under_test', path)
catalog = importlib.util.module_from_spec(spec)
spec.loader.exec_module(catalog)


class FakeClient:
    responses = []
    calls = []
    def __init__(self, **kwargs): pass
    async def __aenter__(self): return self
    async def __aexit__(self, *args): pass
    async def post(self, path, json):
        self.calls.append((path, json))
        return self.responses.pop(0)


class Response:
    def __init__(self, body, status=200): self.body, self.status_code = body, status
    def json(self): return self.body


class Credential:
    client_id = 'test-client'
    secret = 'test-secret'


class CatalogTests(unittest.TestCase):
    def test_barcode_history_preserves_first_seen_and_missing(self):
        old = [{'barcode':'a','first_seen':'day1','last_seen':'day1','is_active':True}]
        result = catalog.barcode_history(old, ['b'], 'day2')
        self.assertEqual(result[0]['first_seen'], 'day1')
        self.assertFalse(result[0]['is_active'])
        self.assertTrue(result[1]['is_active'])
        again = catalog.barcode_history(result, ['a','b'], 'day3')
        self.assertEqual(again[0]['first_seen'], 'day1')
        self.assertEqual(again[1]['first_seen'], 'day2')
        self.assertTrue(old[0]['is_active'])

    def test_barcodes_deduplicate_sources(self):
        self.assertEqual(catalog.snapshot_barcodes({'info':{'barcodes':['a','a','']},'attributes':{'barcode':'b'}}), ['a','b'])

    def run_fetch(self, responses):
        FakeClient.responses, FakeClient.calls = responses, []
        with patch.object(catalog.httpx, 'AsyncClient', FakeClient):
            return asyncio.run(catalog.fetch_catalog(Credential()))

    def test_full_snapshot_and_read_only_endpoints(self):
        rows = self.run_fetch([
            Response({'result':{'items':[{'product_id':1,'offer_id':'one'}],'total':1}}),
            Response({'items':[{'id':1,'offer_id':'one','name':'Test'}]}),
            Response({'result':[{'id':1,'attributes':[]}]}),
        ])
        self.assertEqual(len(rows), 1)
        self.assertEqual([x[0] for x in FakeClient.calls], ['/v3/product/list','/v3/product/info/list','/v4/product/info/attributes'])

    def test_pagination(self):
        rows = self.run_fetch([
            Response({'result':{'items':[{'product_id':1,'offer_id':'one'}],'total':2,'last_id':'next'}}),
            Response({'result':{'items':[{'product_id':2,'offer_id':'two'}],'total':2}}),
            Response({'items':[{'id':1,'offer_id':'one'},{'id':2,'offer_id':'two'}]}),
            Response({'result':[{'id':1},{'id':2}]}),
        ])
        self.assertEqual(len(rows), 2)
        self.assertEqual(FakeClient.calls[1][1]['last_id'], 'next')

    def test_missing_detail_fails_closed(self):
        with self.assertRaises(catalog.CatalogError):
            self.run_fetch([Response({'result':{'items':[{'product_id':1,'offer_id':'one'}],'total':1}}),Response({'items':[]}),Response({'result':[]})])

    def test_auth_error_does_not_echo_secret(self):
        with self.assertRaisesRegex(catalog.CatalogError, 'HTTP 403'):
            self.run_fetch([Response({'secret':'test-secret'},403)])

    def test_repeated_cursor_fails(self):
        with self.assertRaises(catalog.CatalogError):
            self.run_fetch([Response({'result':{'items':[{'product_id':1,'offer_id':'one'}],'total':3,'last_id':'next'}}),Response({'result':{'items':[{'product_id':2,'offer_id':'two'}],'total':3,'last_id':'next'}})])

    def test_empty_catalog(self):
        self.assertEqual(self.run_fetch([Response({'result':{'items':[],'total':0}})]), [])

if __name__ == '__main__': unittest.main()
