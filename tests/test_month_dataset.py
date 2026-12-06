import unittest
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from types import SimpleNamespace
from unittest.mock import Mock,patch

from processing.month_sources import month_days, connection_source, CLOUD_SCHEMA, split_connections
from processing.dataset_config import load_config


class MonthDatasetTest(unittest.TestCase):
    def test_scamper_export_preserves_multistep_order(self):
        sql=(Path(__file__).resolve().parents[1]/'sql/export_scamper_paths_day.sql').read_text()
        self.assertIn('WITH OFFSET AS step_offset ORDER BY step_offset',sql)
        from processing.session_dataset import linear_forward_path
        raw={'src':'s','dst':'c','firsthop':1,'nodes':[
            {'ip':'s','links':[{'steps':[{'ip':'a'},{'ip':'b'}]}]},
            {'ip':'b','links':[{'steps':[{'ip':'c'}]}]}]}
        parsed=linear_forward_path(raw,512)
        self.assertTrue(parsed['is_linear'])
        self.assertEqual(parsed['ip_path'],['s','a','b','c'])

    def test_arrow_fetch_closes_transport_and_cached_cost_is_zero(self):
        from processing.month_sources import fetch
        with tempfile.TemporaryDirectory() as tmp:
            s=connection_source('2026-09-15',load_config(),Path(tmp))
            batch=pa.Table.from_pylist([{'record_type':'coverage','coverage':{'source_connections':0}}],schema=CLOUD_SCHEMA).to_batches()[0]
            rows=SimpleNamespace(total_rows=1,to_arrow_iterable=lambda **kwargs:iter([batch]))
            job=SimpleNamespace(job_id='job',location='US',state='DONE',
                                result=lambda **kwargs:rows,total_bytes_processed=100,total_bytes_billed=200,cache_hit=False)
            client=SimpleNamespace(_credentials=None,query=Mock(return_value=job))
            close=Mock();storage=SimpleNamespace(transport=SimpleNamespace(close=close))
            with patch('google.cloud.bigquery_storage_v1.BigQueryReadClient',return_value=storage):
                result=fetch(client,s,'2026-09-15',100,1000)
            close.assert_called_once()
            self.assertEqual(result['new_billed_bytes'],200)
            self.assertEqual(fetch(client,s,'2026-09-15',100,1000)['new_billed_bytes'],0)
            client.query.assert_called_once()

    def test_nested_bigquery_rows_can_be_written_to_arrow(self):
        from google.cloud.bigquery.table import Row
        from processing.month_sources import plain_row
        nested=Row(('u',123),{'uuid':0,'client_asn':1})
        row=Row(('connection',nested,None),{'record_type':0,'ndt':1,'coverage':2})
        table=pa.Table.from_pylist([plain_row(row)],schema=CLOUD_SCHEMA)
        self.assertEqual(table.to_pylist()[0]['ndt']['client_asn'],123)

    def test_month_range_and_invalid_month(self):
        self.assertEqual(len(month_days('2026-09')),30)
        self.assertEqual(month_days('2026-09')[0],'2026-09-01')
        self.assertEqual(month_days('2026-09')[-1],'2026-09-30')
        for value in ['2026-9','2026-13','../2026-09']:
            with self.assertRaises(ValueError):month_days(value)

    def test_cloud_pairing_filters_anchors_after_full_uniqueness(self):
        from pathlib import Path
        s=connection_source('2026-09-15',load_config(),Path('/tmp/month-test'))
        self.assertIn('COUNT(*) OVER (PARTITION BY download_uuid)',s.sql)
        self.assertIn('download_candidates=1 AND upload_candidates=1',s.sql)
        self.assertIn('client.Network.ASNumber',s.sql)
        self.assertIn('server.Site',s.sql)
        self.assertIn('coverage',s.schema.names)
        self.assertNotEqual(s.signature,connection_source('2026-09-16',load_config(),Path('/tmp/month-test')).signature)

    def test_split_checks_coverage_and_preserves_metadata(self):
        with tempfile.TemporaryDirectory() as tmp:
            work=Path(tmp);cloud=work/'cloud.parquet'
            rows=[{'record_type':'connection','ndt':{'uuid':'x','client_asn':123,'server_site':'site'}},
                  {'record_type':'coverage','coverage':{'source_connections':20,'retained_connections':1}}]
            pq.write_table(pa.Table.from_pylist(rows,schema=CLOUD_SCHEMA),cloud)
            self.assertEqual(split_connections(cloud,'2026-09-15',work),1)
            metadata=pq.read_table(work/'metadata/2026-09-15/covariates.parquet').to_pylist()
            self.assertEqual(metadata[0]['client_asn'],123)
            self.assertEqual(metadata[0]['server_site'],'site')
            rows[-1]['coverage']['retained_connections']=2
            pq.write_table(pa.Table.from_pylist(rows,schema=CLOUD_SCHEMA),cloud)
            with self.assertRaisesRegex(ValueError,'Coverage'):split_connections(cloud,'2026-09-15',work)

    def test_month_package_keeps_covariates_and_rejects_missing_joins(self):
        from tests.test_daily_build import DailyBuildTest
        from processing.session_dataset import build_dataset
        from processing.month_package import package_day
        from processing.month_sources import COVARIATE_SCHEMA,COVERAGE_SCHEMA
        with tempfile.TemporaryDirectory() as tmp:
            work=Path(tmp);DailyBuildTest().prepare(work)
            report=build_dataset('2030-01-02',load_config(),work,{})
            folder=work/'metadata/2030-01-02';folder.mkdir(parents=True)
            schema=pa.schema([('uuid',pa.string())]+list(COVARIATE_SCHEMA))
            rows=[{'uuid':u,'client_asn':10,'server_site':'site'} for u in ['d','u']]
            pq.write_table(pa.Table.from_pylist(rows,schema=schema),folder/'covariates.parquet')
            pq.write_table(pa.Table.from_pylist([],schema=COVERAGE_SCHEMA),folder/'coverage.parquet')
            result=package_day('2030-01-02',work,work/'package',report)
            self.assertEqual(result['sessions'],1)
            data=pq.read_table(work/'package/sessions/day=2030-01-02/data.parquet').to_pylist()
            self.assertEqual(data[0]['download_metadata']['client_asn'],10)
            self.assertEqual(data[0]['upload_metadata']['server_site'],'site')
            pq.write_table(pa.Table.from_pylist(rows[:1],schema=schema),folder/'covariates.parquet')
            with self.assertRaisesRegex(ValueError,'metadata'):package_day('2030-01-02',work,work/'package',report)


if __name__=='__main__':unittest.main()
