"""The merge command already lets structural errors terminate its polling loop."""
from contextlib import nullcontext
from threading import Event
import unittest
from unittest.mock import Mock, patch

from pymysql.err import OperationalError

from scripts import merge_signatures


class MergeCommandTests(unittest.TestCase):
    def test_schema_failure_exits_polling_or_rebuild_without_retry(self):
        for arguments, function in ((['--interval', '2'], 'merge_pending'),
                                    (['--rebuild'], 'rebuild_index')):
            for code in (1054, 1146, 1176):
                error = OperationalError(code, 'synthetic schema mismatch')
                store = Mock()
                stop = Event()
                with self.subTest(arguments=arguments, code=code), \
                        patch('sys.argv', ['merge_signatures', *arguments]), \
                        patch.object(merge_signatures, 'Store', return_value=store) as connect, \
                        patch.object(merge_signatures, function, side_effect=error) as operation, \
                        patch.object(merge_signatures, 'stop_on_signal', return_value=nullcontext(stop)), \
                        patch.object(stop, 'wait') as wait, \
                        self.assertRaises(OperationalError) as raised:
                    merge_signatures.main()
                self.assertIs(raised.exception, error)
                connect.assert_called_once_with()
                operation.assert_called_once()
                store.close.assert_called_once_with()
                wait.assert_not_called()
