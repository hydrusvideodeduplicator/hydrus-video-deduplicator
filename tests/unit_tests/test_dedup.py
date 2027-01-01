from __future__ import annotations

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from hydrusvideodeduplicator.db import DedupeDB
from hydrusvideodeduplicator.dedup import HydrusVideoDeduplicator

PHASH = bytes(range(32))


class TestDedup(unittest.TestCase):
    def setUp(self):
        tmpdir = TemporaryDirectory()
        self.addCleanup(tmpdir.cleanup)
        DedupeDB.set_db_dir(Path(tmpdir.name))
        DedupeDB.create_db()
        self.db = DedupeDB.DedupeDb(DedupeDB.get_db_dir(), DedupeDB.get_db_name())
        self.db.init_connection()
        self.addCleanup(self.db.close)
        self.deduper = HydrusVideoDeduplicator(self.db, client=mock.MagicMock())

    def add_and_search(self, *file_hashes: str) -> int:
        for file_hash in file_hashes:
            self.db.add_to_phashed_files_queue(file_hash, PHASH)
        self.deduper.process_phashed_file_queue()
        return self.deduper.find_potential_duplicates()

    def test_pair_count_same_run(self):
        self.assertEqual(self.add_and_search("a", "b", "c"), 3)

    def test_pair_count_with_previously_searched_files(self):
        self.assertEqual(self.add_and_search("a"), 0)
        self.assertEqual(self.add_and_search("b"), 1)
        self.assertEqual(self.add_and_search("c", "d"), 5)
        self.assertEqual(self.add_and_search(), 0)

    def test_filter_unhashed(self):
        self.add_and_search("a")
        self.db.add_to_phashed_files_queue("b", PHASH)
        self.assertEqual(self.deduper.filter_unhashed(["c", "a", "b", "d"]), ["c", "d"])


if __name__ == "__main__":
    unittest.main(module="test_dedup")
