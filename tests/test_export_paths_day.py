"""Protect full-day exports against schema drift and partial-download loss."""
import tempfile
import unittest
from pathlib import Path

import pyarrow.parquet as pq

from processing.export_paths_day import SCHEMAS, write_pages


class ExportPathsTest(unittest.TestCase):
    def test_null_first_page_preserves_later_asn_and_hops(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "paths.parquet"
            pages = [
                [{"uuid": "a", "hops": [{"hop_number": 0, "asn": None}]}],
                [{"uuid": "b", "hops": [{"hop_number": 0, "asn": 64500}]}],
            ]
            self.assertEqual(write_pages(pages, SCHEMAS["revtr"], target, 2), 2)
            rows = pq.read_table(target).to_pylist()
            self.assertEqual([r["hops"][0]["asn"] for r in rows], [None, 64500])

    def test_incomplete_download_preserves_existing_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "paths.parquet"
            target.write_bytes(b"previous complete file")
            with self.assertRaisesRegex(RuntimeError, "Incomplete export"):
                write_pages([[{"hops": []}]], SCHEMAS["revtr"], target, 2)
            self.assertEqual(target.read_bytes(), b"previous complete file")

    def test_empty_result_is_valid_parquet(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "paths.parquet"
            self.assertEqual(write_pages([], SCHEMAS["trace"], target, 0), 0)
            self.assertEqual(pq.read_metadata(target).num_rows, 0)


if __name__ == "__main__":
    unittest.main()
