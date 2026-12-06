import copy
import tempfile
import unittest
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

import test_daily_build
from processing.dataset_config import load_config
from processing.session_dataset import build_dataset
from processing.summarize_day import summarize,render_markdown


class SummaryTest(unittest.TestCase):
    def test_funnels_reconcile_duplicates_and_ambiguous_observations(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);test_daily_build.DailyBuildTest().prepare(root,duplicate_reverse=True)
            build_dataset('2030-01-02',load_config(),root,{})
            report=summarize('2030-01-02',root)
            funnels={f['id']:f for f in report['funnels']}
            self.assertEqual(funnels['revtr']['stages'][0]['remaining'],3)
            self.assertEqual(funnels['revtr']['stages'][-1]['remaining'],2)
            self.assertEqual(funnels['revtr']['stages'][-1]['excluded'],1)
            self.assertEqual(funnels['sessions']['stages'][0]['remaining'],1)
            self.assertEqual(funnels['sessions']['stages'][-1]['remaining'],0)
            self.assertEqual(report['totals']['bidirectional_sessions'],1)
            for f in report['funnels']:
                for before,after in zip(f['stages'],f['stages'][1:]):
                    self.assertEqual(before['remaining']-after['remaining'],after['excluded'])
            text=render_markdown(report)
            self.assertIn('session',text)
            self.assertIn('scamper',text)

    def test_uses_build_snapshot_and_handles_empty_pairing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);test_daily_build.DailyBuildTest().prepare(root)
            config=copy.deepcopy(load_config());config['pairing']['start_gap_max_seconds']=9
            build_dataset('2030-01-02',config,root,{})
            report=summarize('2030-01-02',root)
            self.assertEqual(report['config']['pairing']['start_gap_max_seconds'],9)
            self.assertEqual(report['totals']['sessions'],0)
            self.assertEqual(report['totals']['analysis_eligible_sessions'],0)

    def test_modified_source_is_not_mixed_with_old_build(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);test_daily_build.DailyBuildTest().prepare(root)
            build_dataset('2030-01-02',load_config(),root,{})
            with (root/'ndt/2030-01-02.parquet').open('ab') as stream:stream.write(b'changed')
            with self.assertRaisesRegex(ValueError,'source.*changed'):
                summarize('2030-01-02',root)

    def test_cumulative_revtr_losses_do_not_double_count_overlapping_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);test_daily_build.DailyBuildTest().prepare(root)
            path=root/'paths/2030-01-02/revtr.parquet'
            table=pq.read_table(path);rows=table.to_pylist();base=rows[0]
            for changes in [{'uuid':None},
                            {'uuid':'failed','stop_reason':'FAILED','is_fallback':True},
                            {'uuid':'fallback','is_fallback':True},
                            {'uuid':'type12'}]:
                row={**copy.deepcopy(base),**changes}
                if changes.get('uuid') in ['failed','type12']:row['hops'][1]['hop_type']=12
                rows.append(row)
            pq.write_table(pa.Table.from_pylist(rows,schema=table.schema),path)
            build_dataset('2030-01-02',load_config(),root,{})
            report=summarize('2030-01-02',root)
            stages=next(f for f in report['funnels'] if f['id']=='revtr')['stages']
            self.assertEqual([s['remaining'] for s in stages],[6,5,4,3,2,1])
            self.assertEqual([s['excluded'] for s in stages],[None,1,1,1,1,1])

    def test_summary_uses_adjusted_checks_and_reports_raw_and_adjusted_timing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);test_daily_build.DailyBuildTest().prepare(root)
            path=root/'paths/2030-01-02/revtr.parquet';table=pq.read_table(path)
            rows=table.to_pylist()
            for row in rows:row['measured_at']+=14400
            pq.write_table(pa.Table.from_pylist(rows,schema=table.schema),path)
            config=load_config();config['association']['revtr_time_correction_seconds']=-14400
            build_dataset('2030-01-02',config,root,{})
            report=summarize('2030-01-02',root)
            reverse=next(r for r in report['timing_diagnostics'] if r['direction']=='client_to_server')
            self.assertEqual(reverse['raw_time_matches'],0)
            self.assertEqual(reverse['adjusted_time_matches'],1)
            self.assertEqual(reverse['raw_median_gap_seconds'],14401)
            self.assertEqual(reverse['adjusted_median_gap_seconds'],1)
            self.assertEqual(report['totals']['analysis_eligible_sessions'],1)
            self.assertIn('-14400',render_markdown(report))
