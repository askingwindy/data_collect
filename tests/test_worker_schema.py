"""Only confirmed structural MySQL failures stop polling workers."""
from contextlib import redirect_stderr
import io
import unittest
from unittest.mock import Mock, patch

from pymysql.err import OperationalError, ProgrammingError

from datacollect.worker import raise_schema_error
from datacollect import pair_review


class WorkerSchemaTests(unittest.TestCase):
    def test_claimed_pair_keeps_original_retry_before_schema_exit(self):
        task = dict(task_id=7, attempt_no=2)
        error = OperationalError(1054, 'column missing')
        for release_error in (None, OperationalError(1146, 'release table missing')):
            with self.subTest(release_error=release_error), \
                    patch.object(pair_review, 'claim', return_value=task), \
                    patch.object(pair_review, 'original', side_effect=error), \
                    patch.object(pair_review, 'retry', side_effect=release_error) as retry, \
                    redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as raised:
                store = Mock()
                pair_review.verify_one(store, 'worker')
            self.assertEqual(raised.exception.code, 78)
            retry.assert_called_once_with(store, task, error)

    def test_explicit_mysql_schema_errors_and_wrapped_causes_stop_without_sql(self):
        for kind, code in ((OperationalError, 1054), (ProgrammingError, 1146), (OperationalError, 1176)):
            for wrapped in (False, True):
                error = kind(code, 'private SQL or connection information')
                if wrapped:
                    outer = ValueError('schema update required')
                    outer.__cause__ = error
                    error = outer
                with self.subTest(code=code, wrapped=wrapped), redirect_stderr(io.StringIO()) as output:
                    with self.assertRaises(SystemExit) as raised:
                        raise_schema_error(error)
                    self.assertEqual(raised.exception.code, 78)
                    self.assertNotIn('private SQL', output.getvalue())

    def test_transient_and_non_mysql_errors_keep_original_handling(self):
        for error in (OperationalError(1213, 'deadlock'), OperationalError(1205, 'lock wait'),
                      OperationalError(2006, 'connection'), ValueError(1054, 'content error')):
            with self.subTest(error=error), redirect_stderr(io.StringIO()) as output:
                self.assertIsNone(raise_schema_error(error))
                self.assertEqual(output.getvalue(), '')
