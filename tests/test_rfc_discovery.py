"""Official-index RFC discovery uses native boundaries and the existing manifest."""
import csv
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from datacollect import rfc_discovery as rfc
from datacollect.pipeline import FIELDS, manifest


def index(entries):
    return ('<rfc-index xmlns="https://www.rfc-editor.org/rfc-index">'+''.join(
        f'<rfc-entry><doc-id>RFC{n:04d}</doc-id><title>Engineering protocol {n}</title>'
        f'<page-count>{pages}</page-count><current-status>PROPOSED STANDARD</current-status>'
        '<format><file-format>TXT</file-format><char-count>128001</char-count></format></rfc-entry>'
        for n,pages in entries)+'</rfc-index>').encode()


def body(number):
    return (f'Request for Comments: {number}\n\nProtocol implementation specification\n'
            f'Copyright and licence: {rfc.RFC_RIGHTS}\n').encode()


class RFCDiscoveryTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.index = index([(100,61),(200,80),(300,12)])
        no_db = patch.object(rfc,'Store',side_effect=AssertionError('Discovery default must not connect to a database'))
        no_db.start(); self.addCleanup(no_db.stop)

    def run_discovery(self, *, errors=None, **options):
        errors = errors or {}
        def get(url, **kwargs):
            if url == rfc.INDEX_URL: return self.index
            number = int(url.rsplit('rfc',1)[1].split('.')[0])
            if number in errors: raise errors[number]
            return body(number)
        with patch.object(rfc.http_client,'get_bytes',side_effect=get) as network:
            report = rfc.discover(self.folder,min_bytes=1,**options)
        return report,network

    def test_parse_namespaced_index_keeps_lengths_as_hints(self):
        self.assertEqual(rfc.INDEX_URL,'https://www.rfc-editor.org/rfc-index.xml')
        rows,errors = rfc.parse_index(self.index)
        self.assertEqual(errors,[])
        self.assertEqual(rows[0]['number'],100)
        self.assertEqual(rows[0]['page_count'],61)
        self.assertEqual(rows[0]['index_char_count'],128001)
        self.assertNotIn('expected_bytes',rows[0])

    def test_index_transport_failure_persists_summary_and_ledger_without_database(self):
        with patch.object(rfc.http_client,'get_bytes',side_effect=OSError('Fixture index unavailable')):
            report = rfc.discover(self.folder)
        self.assertEqual((report['status'],report['stage']),('failed','index_fetch'))
        self.assertIn('Fixture index unavailable',report['reason'])
        self.assertEqual(json.loads((self.folder/'summary.json').read_text()),report)
        self.assertEqual(json.loads((self.folder/'discovery.jsonl').read_text()),report)
        self.assertFalse((self.folder/'manifest.csv').exists())

    def test_malformed_cached_index_retains_prior_manifest_and_records_parse_failure(self):
        self.run_discovery(limit=1)
        original = (self.folder/'manifest.csv').read_bytes()
        (self.folder/'rfc-index.xml').write_bytes(b'<rfc-index><unfinished>')
        with patch.object(rfc.http_client,'get_bytes',side_effect=AssertionError('Cached read only')):
            report = rfc.discover(self.folder)
        self.assertEqual((report['status'],report['stage']),('failed','index_parse'))
        self.assertEqual((self.folder/'manifest.csv').read_bytes(),original)
        ledger = [json.loads(line) for line in (self.folder/'discovery.jsonl').read_text().splitlines()]
        self.assertEqual(len(ledger),2)
        self.assertEqual(json.loads((self.folder/'summary.json').read_text()),report)

    def test_default_ranks_official_metadata_and_emits_existing_manifest(self):
        report,network = self.run_discovery(limit=2)
        self.assertEqual([r['number'] for r in report['observations']],[200,100])
        self.assertEqual(network.call_count,3)
        rows = manifest(self.folder/'manifest.csv')
        self.assertEqual([r['native_key'] for r in rows],['rfc100','rfc200'])
        self.assertEqual(rows[0]['expected_bytes'],str(len(body(100))))
        self.assertEqual(rows[0]['rights_url'],rfc.RFC_RIGHTS)
        self.assertEqual((report['registered'],report['formally_selected'],report['licence_approved']),(False,0,0))

    def test_repeat_uses_cached_fixed_numbered_objects_and_appends_ledger(self):
        self.run_discovery(limit=2)
        first = (self.folder/'manifest.csv').read_bytes()
        report,network = self.run_discovery(limit=2)
        network.assert_not_called()
        self.assertTrue(report['index_cached'])
        self.assertEqual((self.folder/'manifest.csv').read_bytes(),first)
        records = [json.loads(line) for line in (self.folder/'discovery.jsonl').read_text().splitlines()]
        self.assertEqual(len(records),2)
        self.assertEqual(records[1]['previous_manifest_rows'],2)

    def test_history_duplicate_is_excluded_before_native_download(self):
        historical = self.folder/'history.csv'
        row = dict(channel='RFC Editor',project='IETF RFC',kind='standard',native_key='rfc200',
                   url='https://www.rfc-editor.org/rfc/rfc200.txt',rights_url=rfc.RFC_RIGHTS,
                   domain='Network Protocol',primary_language='Text',type='standard',expected_bytes='1')
        with historical.open('w',newline='') as stream:
            writer = csv.DictWriter(stream,fieldnames=FIELDS); writer.writeheader(); writer.writerow(row)
        report,network = self.run_discovery(limit=2,exclude_manifests=[historical])
        self.assertEqual(network.call_count,2)
        self.assertEqual(report['manifest_rows'],1)
        self.assertEqual(report['observations'][0]['status'],'history_excluded')

    def test_failed_source_does_not_block_next_and_retry_reuses_same_object(self):
        report,_ = self.run_discovery(limit=2,errors={200:OSError('Fixture transport failure')})
        self.assertEqual([r['status'] for r in report['observations']],['error','manifest_candidate'])
        self.assertEqual(report['manifest_rows'],1)
        report,network = self.run_discovery(limit=2)
        self.assertEqual(network.call_count,1)
        self.assertEqual(report['manifest_rows'],2)
        ledger = [json.loads(line) for line in (self.folder/'discovery.jsonl').read_text().splitlines()]
        self.assertEqual(ledger[0]['observations'][0]['status'],'error')

    def test_explicit_probe_uses_index_membership_and_exact_native_boundary(self):
        report,_ = self.run_discovery(limit=3,numbers=[300,999])
        self.assertEqual(report['manifest_rows'],1)
        self.assertEqual(report['observations'][0]['status'],'index_missing')
        self.assertEqual(report['observations'][1]['number'],300)
        self.assertTrue(report['observations'][1]['boundary']['ietf_rights_link_in_body'])

    def test_invalid_boundary_or_below_size_hint_is_never_manifested(self):
        with patch.object(rfc.http_client,'get_bytes',side_effect=[self.index,b'Request for Comments: 999\n',body(100)]):
            report = rfc.discover(self.folder,limit=2,min_bytes=1000)
        self.assertEqual(report['manifest_rows'],0)
        self.assertEqual([r['status'] for r in report['observations']],['error','below_size_hint'])

    def test_duplicate_or_bad_index_entries_preserve_other_numbers(self):
        raw = self.index.replace(b'</rfc-index>',b'<rfc-entry><doc-id>RFC0200</doc-id></rfc-entry>'
                                b'<rfc-entry><doc-id>RFCXXXX</doc-id></rfc-entry></rfc-index>')
        rows,errors = rfc.parse_index(raw)
        self.assertEqual(len(rows),3)
        self.assertEqual(len(errors),2)
        with self.assertRaises(ValueError): rfc.parse_index(b'<html/>')

    def test_zero_pages_in_historical_official_records_are_unknown_length_not_errors(self):
        entries,errors = rfc.parse_index(index([(8,0),(9110,194)]))
        self.assertEqual(errors,[])
        self.assertIsNone(entries[0]['page_count'])
        self.assertEqual(entries[0]['index_page_count'],0)

    def test_pdf_only_and_unknown_page_count_are_traced_exclusions_not_errors(self):
        self.index = index([(8,0),(9,0),(200,80)]).replace(b'<file-format>TXT</file-format>',
                   b'<file-format>PDF</file-format>',1)
        report,network = self.run_discovery(limit=2)
        self.assertEqual(report['status'],'ready')
        self.assertEqual(report['index_metadata'],dict(unknown_page_count=2,no_txt_format=1))
        self.assertEqual(report['screening_counts']['non_text_format'],1)
        self.assertEqual(report['screening_counts']['unknown_page_count'],1)
        self.assertEqual([r['status'] for r in report['observations']],['format_excluded','length_unknown','manifest_candidate'])
        self.assertEqual(network.call_count,2)

    def test_nonnumeric_page_count_remains_explicit_index_error(self):
        entries,errors = rfc.parse_index(index([(100,60),(200,80)]).replace(b'<page-count>60',b'<page-count>unknown'))
        self.assertEqual(len(entries),1)
        self.assertEqual(len(errors),1)
        self.assertEqual(errors[0]['status'],'index_error')

    def test_rfc_rights_uses_official_target_preserves_reference_and_actual_source(self):
        from datacollect.origins import RFC_RIGHTS_FETCH
        from datacollect.pipeline import fetch
        from tests.test_native_origins import FixtureStore, Response, RFC, rfc as row
        store = FixtureStore(self.folder)
        record = row(item_id=8,attempt_id=4)
        def download(url, redirect):
            if url == record['url']: return Response(url,'text/plain',RFC)
            self.assertEqual(url,RFC_RIGHTS_FETCH)
            return Response(url,'text/html',b'<html>Official current terms fixture</html>')
        with patch('datacollect.pipeline.open_native',side_effect=download) as request:
            raw,rights,proof = fetch(store,record)
        self.assertEqual(raw,RFC)
        self.assertEqual(request.call_count,2)
        self.assertEqual(record['rights_url'],rfc.RFC_RIGHTS)
        self.assertEqual(proof['rights_url'],rfc.RFC_RIGHTS)
        self.assertEqual(proof['rights_reference_url'],rfc.RFC_RIGHTS)
        self.assertEqual(proof['rights_final_url'],RFC_RIGHTS_FETCH)
        self.assertEqual(proof['rights_status'],'candidate_unreviewed')

    def test_explicit_registration_reuses_standard_registration_without_claims(self):
        store = Mock()
        with patch.object(rfc,'Store',return_value=store), \
                patch.object(rfc,'register_manifest',return_value=([71,72],[])) as register:
            report,_ = self.run_discovery(limit=2,register=True)
        register.assert_called_once_with(store,self.folder/'manifest.csv')
        self.assertEqual(report['ids'],[71,72])
        self.assertTrue(report['registered'])
        store.close.assert_called_once()
        store.claim.assert_not_called()


if __name__ == '__main__':
    unittest.main()
