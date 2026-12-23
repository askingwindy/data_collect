"""Unit coverage for the next-candidate slice used by a mining cycle."""
import unittest
from scripts.next_mining_batch import choose


class MiningBatchTests(unittest.TestCase):
    def rows(self):
        return [dict(project='a/one', catalog_match='1'),
                dict(project='b/two', catalog_match='0'),
                dict(project='a/one', catalog_match='1'),
                dict(project='c/three', catalog_match='1'),
                dict(project='d/four', catalog_match='1')]

    def test_skips_registered_and_duplicate_projects(self):
        picked = choose(self.rows(), {'a/one'}, 2)
        self.assertEqual([r['project'] for r in picked], ['b/two', 'c/three'])

    def test_catalog_only_keeps_empty_rows_for_sampling_when_not_set(self):
        self.assertEqual([r['project'] for r in choose(self.rows(), set(), 3, catalog_only=True)],
                         ['a/one', 'c/three', 'd/four'])
        self.assertEqual([r['project'] for r in choose(self.rows(), set(), 2)], ['a/one', 'b/two'])

    def test_limit_and_no_duplicate(self):
        self.assertEqual(len(choose(self.rows(), set(), 99)), 4)
        with self.assertRaises(ValueError):
            choose(self.rows(), set(), 0)


if __name__ == '__main__':
    unittest.main()
