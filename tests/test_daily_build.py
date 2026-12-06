import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from processing.export_query import SCHEMA as NDT_SCHEMA
from processing.daily_exports import SCAMPER_SCHEMA
from processing.dataset_config import load_config
from processing.export_paths_day import SCHEMAS
from processing.session_dataset import build_dataset


class DailyBuildTest(unittest.TestCase):
    def test_proxy_head_uses_unique_paired_revtr_asn_and_rejects_conflicts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.prepare(root)
            path=root/'paths/2030-01-02/revtr.parquet'
            rows=pq.read_table(path).to_pylist()
            for row in rows:
                row['src']='proxy';row['hops'][-1]['hop_ip']='proxy'
            pq.write_table(pa.Table.from_pylist(rows,schema=SCHEMAS['revtr']),path)
            first=build_dataset('2030-01-02',load_config(),root,{})
            def forward():
                return [r for r in pq.read_table(root/'datasets/2030-01-02/current/path_observations.parquet').to_pylist()
                        if r['direction']=='server_to_client'][0]
            self.assertEqual(forward()['asn_path'],[30,20,10])
            self.assertEqual(forward()['head_asn_inference'],'paired_revtr_site_proxy')
            self.assertEqual(first['counts']['forward_heads_inferred'],1)
            rows[1]['hops'][-1]['asn']=40
            pq.write_table(pa.Table.from_pylist(rows,schema=SCHEMAS['revtr']),path)
            build_dataset('2030-01-02',load_config(),root,{})
            self.assertEqual(forward()['asn_path'],[None,20,10])
            self.assertIsNone(forward()['head_asn_inferred'])

    def prepare(self,root,day='2030-01-02',duplicate_reverse=False,invalid_speed=False):
        paths=root/'paths'/day;paths.mkdir(parents=True)
        (root/'ndt').mkdir(exist_ok=True)
        base=dt.datetime.fromisoformat(day).replace(tzinfo=dt.timezone.utc)
        records=[]
        for uid,direction,start,end,speed in [('d','download',0,10,100),('u','upload',10.25,20,20)]:
            records.append({'uuid':uid,'test_time':base+dt.timedelta(seconds=start),
                'start_time':base+dt.timedelta(seconds=start),'end_time':base+dt.timedelta(seconds=end),
                'client_ip':'c','server_ip':'s','direction':direction,
                'throughput_mbps':None if invalid_speed and uid=='u' else speed})
        pq.write_table(pa.Table.from_pylist(records,schema=NDT_SCHEMA),root/'ndt'/f'{day}.parquet')
        r={'uuid':'d','measurement_id':1,'measured_at':int(base.timestamp()+1),'src':'s','dst':'c',
           'stop_reason':'REACHES','is_fallback':False,
           'hops':[{'hop_number':i,'hop_ip':ip,'asn':asn,'hop_type':kind}
                   for i,(ip,asn,kind) in enumerate([('c',10,1),('r',20,5),('s',30,5)])]}
        rows=[r,r.copy()]
        if duplicate_reverse:rows.append({**r,'measurement_id':2,'measured_at':int(base.timestamp()+2)})
        pq.write_table(pa.Table.from_pylist(rows,schema=SCHEMAS['revtr']),paths/'revtr.parquet')
        f={'uuid':'d','metadata_uuid':'d','cached_result':False,'src':'s','dst':'c',
           'measured_at':base.timestamp()+0.5,'firsthop':1,
           'nodes':[{'ip':'r','links':[{'steps':[{'ip':'c'}]}]}]}
        pq.write_table(pa.Table.from_pylist([f],schema=SCAMPER_SCHEMA),paths/'scamper.parquet')

    def test_nested_paths_do_not_expand_sessions_and_cache_is_reused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.prepare(root,duplicate_reverse=True)
            config=load_config();report=build_dataset('2030-01-02',config,root,{})
            rows=pq.read_table(root/'datasets/2030-01-02/current/sessions.parquet').to_pylist()
            self.assertEqual(len(rows),1)
            self.assertEqual(rows[0]['download_mbps'],100)
            self.assertEqual(rows[0]['upload_mbps'],20)
            self.assertEqual(len(rows[0]['download_reverse_paths']),2)
            self.assertEqual(rows[0]['download_forward_paths'][0]['asn_path'],[30,20,10])
            self.assertTrue(rows[0]['has_bidirectional_as_paths'])
            self.assertFalse(rows[0]['analysis_eligible'])
            again=build_dataset('2030-01-02',config,root,{})
            self.assertEqual(again['build_id'],report['build_id'])

    def test_configuration_changes_pairing_and_preserves_prior_generation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.prepare(root,'2030-02-03')
            config=load_config();first=build_dataset('2030-02-03',config,root,{})
            self.assertEqual(first['counts']['analysis_eligible_sessions'],1)
            config['pairing']['start_gap_max_seconds']=9
            second=build_dataset('2030-02-03',config,root,{})
            self.assertEqual(second['counts']['sessions'],0)
            self.assertNotEqual(second['build_id'],first['build_id'])
            self.assertTrue((root/'datasets/2030-02-03/builds'/first['build_id']/'sessions.parquet').exists())

    def test_missing_throughput_is_retained_without_log_metric(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.prepare(root,invalid_speed=True)
            build_dataset('2030-01-02',load_config(),root,{})
            row=pq.read_table(root/'datasets/2030-01-02/current/sessions.parquet').to_pylist()[0]
            self.assertFalse(row['throughput_valid'])
            self.assertIsNone(row['log_upload_download'])
            self.assertFalse(row['analysis_eligible'])

    def test_large_clock_gap_stays_visible_and_disqualifies_strict_subset(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.prepare(root)
            path=root/'paths/2030-01-02/revtr.parquet'
            rows=pq.read_table(path).to_pylist()
            for row in rows:row['measured_at']+=14400
            pq.write_table(pa.Table.from_pylist(rows,schema=SCHEMAS['revtr']),path)
            build_dataset('2030-01-02',load_config(),root,{})
            row=pq.read_table(root/'datasets/2030-01-02/current/sessions.parquet').to_pylist()[0]
            self.assertTrue(row['has_bidirectional_as_paths'])
            self.assertFalse(row['analysis_eligible'])
            self.assertEqual(row['download_reverse_paths'][0]['ndt_time_gap_seconds'],14401)

    def test_revtr_correction_preserves_raw_times_and_leaves_forward_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.prepare(root)
            path=root/'paths/2030-01-02/revtr.parquet'
            rows=pq.read_table(path).to_pylist()
            for row in rows:row['measured_at']+=14400
            pq.write_table(pa.Table.from_pylist(rows,schema=SCHEMAS['revtr']),path)
            config=load_config();before=build_dataset('2030-01-02',config,root,{})
            config['association']['revtr_time_correction_seconds']=-14400.0
            after=build_dataset('2030-01-02',config,root,{})
            row=pq.read_table(root/'datasets/2030-01-02/current/sessions.parquet').to_pylist()[0]
            reverse=row['download_reverse_paths'][0];forward=row['download_forward_paths'][0]
            self.assertEqual(before['counts']['analysis_eligible_sessions'],0)
            self.assertEqual(after['counts']['analysis_eligible_sessions'],1)
            self.assertEqual(reverse['ndt_time_gap_seconds'],14401)
            self.assertEqual(reverse['time_correction_seconds'],-14400)
            self.assertEqual(reverse['adjusted_ndt_time_gap_seconds'],1)
            self.assertEqual(reverse['adjusted_measured_at'],reverse['measured_at']-14400)
            self.assertFalse(reverse['raw_time_match'])
            self.assertTrue(reverse['time_match'])
            self.assertEqual(forward['time_correction_seconds'],0)
            self.assertEqual(forward['adjusted_measured_at'],forward['measured_at'])
            self.assertEqual(forward['adjusted_ndt_time_gap_seconds'],0.5)
            self.assertTrue((root/'datasets/2030-01-02/builds'/before['build_id']/'sessions.parquet').exists())
