import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from processing.daily_exports import sources,cached_source,ensure_sources
from processing.dataset_config import load_config


class DailyExportCacheTest(unittest.TestCase):
    def test_two_dates_keep_independent_ndt_export_metadata(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);planned=[]
            for day in ['2030-01-02','2030-01-03']:
                source=sources(day,load_config(),root)[0]
                source.output.parent.mkdir(parents=True,exist_ok=True)
                pq.write_table(pa.Table.from_pylist([],schema=source.schema),source.output)
                source.metadata.write_text(json.dumps({'signature':source.signature,'day':day,
                    'rows':0,'file_bytes':source.output.stat().st_size}))
                planned.append((source,day))
            for source,day in planned:
                self.assertIsNotNone(cached_source(source,day))
                self.assertEqual(cached_source(source,day)['day'],day)

    def test_offline_missing_sources_stops_before_authentication(self):
        with tempfile.TemporaryDirectory() as tmp,patch('processing.daily_exports.bigquery.Client') as client:
            with self.assertRaises(FileNotFoundError):
                ensure_sources('2030-01-02',load_config(),Path(tmp),offline=True)
            client.assert_not_called()

    def test_combined_budget_rejects_before_any_data_query(self):
        class DryOnlyClient:
            def query(self,sql,job_config):
                if not job_config.dry_run:raise AssertionError('Budget violation submitted a data query')
                return SimpleNamespace(total_bytes_processed=2*1024**3)
        config=load_config();config['bigquery']['max_scan_gib']=3
        with tempfile.TemporaryDirectory() as tmp,patch('processing.daily_exports.bigquery.Client',return_value=DryOnlyClient()):
            with self.assertRaisesRegex(ValueError,'exceeds configured budget'):
                ensure_sources('2030-01-02',config,Path(tmp))
            self.assertEqual(list(Path(tmp).rglob('*.parquet')),[])

    def test_quality_change_invalidates_scoped_forward_export(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);config=load_config()
            source=sources('2030-01-02',config,root)[2]
            source.output.parent.mkdir(parents=True)
            pq.write_table(pa.Table.from_pylist([],schema=source.schema),source.output)
            source.metadata.write_text(json.dumps({'signature':source.signature,'rows':0,
                'file_bytes':source.output.stat().st_size}))
            self.assertIsNotNone(cached_source(source,'2030-01-02'))
            config['revtr']['exclude_hop_types']=[]
            changed=sources('2030-01-02',config,root)[2]
            self.assertIsNone(cached_source(changed,'2030-01-02'))
