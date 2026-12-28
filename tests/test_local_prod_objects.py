"""Prod local retention uses real object I/O and never connects to external services."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from datacollect.objects import Objects, production_storage
from datacollect.store import Store
from scripts import check_prod


class LocalProdObjectsTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.work = Path(self.enterContext(TemporaryDirectory()))

    def prod_environment(self, **extra):
        os.environ.update(dict(DATACOLLECT_MODE='prod', DATACOLLECT_OBJECT_STORAGE='local',
                               DATACOLLECT_DB_HOST='mysql.example.invalid',
                               DATACOLLECT_DB_NAME='formal_corpus', DATACOLLECT_DB_USER='collector',
                               DATACOLLECT_WORK_ROOT=str(self.work), **extra))

    def fake_oss(self):
        sdk = ModuleType('oss2')
        sdk.Bucket = Mock(return_value=Mock())
        sdk.ProviderAuth = Mock()
        credentials = ModuleType('oss2.credentials')
        credentials.EnvironmentVariableCredentialsProvider = Mock(return_value=Mock())
        self.enterContext(patch.dict('sys.modules', {'oss2': sdk, 'oss2.credentials': credentials}))
        os.environ.update(DATACOLLECT_OSS_ENDPOINT='https://oss.example.invalid',
                          DATACOLLECT_OSS_BUCKET='fixture-bucket', DATACOLLECT_OSS_PREFIX='formal')
        return sdk, credentials.EnvironmentVariableCredentialsProvider.return_value

    def test_local_prod_keeps_original_keys_and_streaming_immutable_objects(self):
        self.prod_environment()
        objects = Objects.configured('prod', self.work)
        self.assertEqual(objects.root, self.work / 'objects')
        self.assertIsNone(objects.bucket)
        data = ('完整原件\n' * 1000).encode()
        source = self.work / 'source'
        source.write_bytes(data)
        for key in ('raw/31/2.bin', 'rights/31/2.txt', 'text/ab/body.txt', 'proof/ab/evidence.json'):
            self.assertEqual(objects.put_file(key, source), key)
            self.assertTrue(objects.exists(key))
            with objects.materialize_file(key) as decoded:
                self.assertEqual(decoded.read_bytes(), data)
            stored = (self.work / 'objects' / key).read_bytes()
            objects.put(key, data)
            with self.assertRaisesRegex(ValueError, 'Object readback differs'):
                objects.put(key, b'changed')
            self.assertEqual((self.work / 'objects' / key).read_bytes(), stored)
        self.assertFalse((self.work / 'raw').exists())

    def test_prod_store_stays_formal_and_uses_shared_mysql(self):
        self.prod_environment()
        with patch('datacollect.store.pymysql.connect') as connect:
            store = Store()
        self.assertEqual(store.mode, 'prod')
        self.assertFalse(store.simulation)
        self.assertEqual(store.database, 'formal_corpus')
        self.assertEqual(store.objects.root, self.work.resolve() / 'objects')
        self.assertEqual(connect.call_args.kwargs['host'], 'mysql.example.invalid')
        self.assertIsNone(connect.call_args.kwargs['unix_socket'])

    def test_dev_ignores_prod_storage_and_keeps_its_existing_root(self):
        for setting in ('local', 'oss', 'unknown'):
            os.environ['DATACOLLECT_OBJECT_STORAGE'] = setting
            objects = Objects.configured('dev', self.work)
            self.assertEqual(objects.root, self.work)
            self.assertIsNone(objects.bucket)
        with self.assertRaisesRegex(ValueError, 'DATACOLLECT_MODE'):
            Objects.configured('other', self.work)

    def test_oss_is_default_and_unknown_or_missing_configuration_never_falls_back(self):
        self.assertEqual(production_storage(), 'oss')
        for setting in (None, 'oss'):
            if setting is not None:
                os.environ['DATACOLLECT_OBJECT_STORAGE'] = setting
            with self.assertRaisesRegex(ValueError, 'prod requires OSS'):
                Objects.configured('prod', self.work)
        for setting in ('', 'filesystem', 'LOCAL'):
            os.environ['DATACOLLECT_OBJECT_STORAGE'] = setting
            with self.assertRaisesRegex(ValueError, 'DATACOLLECT_OBJECT_STORAGE'):
                production_storage()
            with self.assertRaises(ValueError):
                Objects.configured('prod', self.work)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_explicit_oss_initializer_bypasses_local_selection_and_propagates_sdk_failure(self):
        self.prod_environment()
        sdk, provider = self.fake_oss()
        objects = Objects.configured_oss(self.work)
        self.assertIs(objects.bucket, sdk.Bucket.return_value)
        self.assertEqual(objects.prefix, 'formal/')
        provider.get_credentials.assert_called_once_with()
        os.environ['DATACOLLECT_OBJECT_STORAGE'] = 'oss'
        provider.get_credentials.side_effect = RuntimeError('fixture credential failure')
        with self.assertRaisesRegex(RuntimeError, 'fixture credential failure'):
            Objects.configured('prod', self.work)
        provider.get_credentials.side_effect = None
        sdk.Bucket.side_effect = OSError('fixture endpoint failure')
        with self.assertRaisesRegex(OSError, 'fixture endpoint failure'):
            Objects.configured('prod', self.work)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_oss_write_failure_does_not_publish_a_local_object(self):
        os.environ['DATACOLLECT_OBJECT_STORAGE'] = 'oss'
        sdk, _ = self.fake_oss()
        sdk.Bucket.return_value.put_object.side_effect = OSError('fixture upload failure')
        objects = Objects.configured('prod', self.work)
        with self.assertRaisesRegex(OSError, 'OSS write failed'):
            objects.put('raw/31/1.bin', b'original source')
        self.assertFalse((self.work / 'raw/31/1.bin').exists())
        self.assertFalse((self.work / 'objects').exists())

    def test_local_configuration_keeps_all_formal_shared_database_requirements(self):
        self.prod_environment()
        self.assertEqual(check_prod.configuration_issues(), [])
        for name in ('DATACOLLECT_DB_HOST', 'DATACOLLECT_DB_NAME', 'DATACOLLECT_DB_USER',
                     'DATACOLLECT_WORK_ROOT'):
            with patch.dict(os.environ, {name: ''}):
                self.assertIn(name, check_prod.configuration_issues())
        for host in ('localhost', '127.0.0.1', '::1'):
            with patch.dict(os.environ, DATACOLLECT_DB_HOST=host):
                self.assertIn('DATACOLLECT_DB_HOST', check_prod.configuration_issues())
        with patch.dict(os.environ, DATACOLLECT_DB_SOCKET='/fixture/mysql.sock',
                        DATACOLLECT_DB_PORT='0', DATACOLLECT_MODE='dev'):
            self.assertTrue({'DATACOLLECT_DB_SOCKET', 'DATACOLLECT_DB_PORT', 'DATACOLLECT_MODE'}
                            <= set(check_prod.configuration_issues()))
        with patch.dict(os.environ, DATACOLLECT_OBJECT_STORAGE='invalid'):
            self.assertIn('DATACOLLECT_OBJECT_STORAGE', check_prod.configuration_issues())
        os.environ.pop('DATACOLLECT_OBJECT_STORAGE')
        self.assertIn('OSS_ACCESS_KEY_SECRET', check_prod.configuration_issues())

    def test_local_probe_is_explicit_and_read_only_never_opens_remote_services(self):
        self.prod_environment()
        with patch.object(check_prod, 'Store') as connect:
            for args, code, status in (([], 0, 'configuration_present'),
                                       (['--read-only'], 1, 'local_storage_only'),
                                       (['--read-only', '--item', '31', '--expect', 'a' * 64],
                                        1, 'local_storage_only')):
                with redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(check_prod.main(args), code)
                report = json.loads(output.getvalue())
                self.assertEqual(report['status'], status)
                self.assertEqual(report['object_storage'], 'local')
                self.assertFalse(report['connected'])
                self.assertFalse(report['oss_sample_read'])
                self.assertFalse(report['cross_node_oss_verified'])
                self.assertIn('does not verify cross-node OSS', report['note'])
            connect.assert_not_called()
        store = SimpleNamespace(mode='prod', objects=Objects(self.work))
        self.assertEqual(check_prod.read_sample(store)['status'], 'local_storage_only')


if __name__ == '__main__':
    unittest.main()
