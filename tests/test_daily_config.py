import tempfile
import unittest
from pathlib import Path

from processing.dataset_config import load_config


class ConfigTest(unittest.TestCase):
    def test_defaults_preserve_v1_and_overrides_are_independent(self):
        defaults = load_config()
        self.assertEqual(defaults['pairing']['start_gap_min_seconds'], 3)
        self.assertEqual(defaults['pairing']['start_gap_max_seconds'], 20)
        self.assertEqual(defaults['pairing']['transition_gap_max_seconds'], 5)
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'config.toml'
            p.write_text('[pairing]\nstart_gap_max_seconds=12.5\n')
            self.assertEqual(load_config(p)['pairing']['start_gap_max_seconds'],12.5)
            self.assertEqual(load_config()['pairing']['start_gap_max_seconds'],20)

    def test_invalid_and_misspelled_config_is_rejected(self):
        for text in ['[pairing]\nstart_gap_max_seconds=2\n',
                     '[pairing]\nstart_gap_max_second=20\n',
                     '[pairing]\nstart_gap_max_seconds=true\n',
                     '[bigquery]\nmax_scan_gib=nan\n',
                     '[association]\nrevtr_time_correction_seconds=inf\n',
                     '[association]\nrevtr_time_correction_seconds=true\n',
                     '[association]\nmax_time_gap_seconds=-1\n']:
            with self.subTest(text=text),tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp)/'bad.toml';p.write_text(text)
                with self.assertRaises(ValueError):load_config(p)

    def test_signed_revtr_correction_can_be_loaded_from_experiment_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'config.toml'
            p.write_text('[association]\nrevtr_time_correction_seconds=-14400.0\n')
            self.assertEqual(load_config(p)['association']['revtr_time_correction_seconds'],-14400)
            self.assertEqual(load_config()['association']['revtr_time_correction_seconds'],0)
