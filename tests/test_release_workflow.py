"""Cold-start contracts for the code-only release."""
from contextlib import redirect_stdout
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from processing import build_month
from processing.dataset_config import load_config


class ReleaseWorkflowTests(unittest.TestCase):
    def test_generated_package_description_uses_actual_timestamp_profile(self):
        for correction in (0.,-14400.):
            with self.subTest(correction=correction),tempfile.TemporaryDirectory() as tmp:
                config=load_config();config["association"]["revtr_time_correction_seconds"]=correction
                build_month.write_readme(Path(tmp),"2026-09",config)
                text=(Path(tmp)/"README.md").read_text()
                self.assertIn(f"{correction:g} seconds",text)

    def test_month_build_does_not_require_a_historical_reference_dataset(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);day='2026-09-01';config=load_config()
            estimates={day:{'new_query_budget_bytes':0}}
            def finish(month,days,output,estimates,config,archive,archive_root):
                archive.write_bytes(b'test archive')
                return {'sessions':1,'eligible_sessions':1,'path_candidates':2},archive
            with patch.object(build_month,'ROOT',root),patch.object(sys,'argv',['build_month','--execute']),patch.object(build_month,'load_config',return_value=config),patch.object(build_month,'month_days',return_value=[day]),patch.object(build_month.bigquery,'Client'),patch.object(build_month,'preflight',return_value=estimates),patch.object(build_month,'fetch_day',return_value={'test':'source'}) as fetch,patch.object(build_month,'build_dataset',return_value={'test':'report'}),patch.object(build_month,'package_day',return_value={'sessions':1,'eligible_sessions':1}),patch.object(build_month,'write_readme'),patch.object(build_month,'finalize_package',side_effect=finish),redirect_stdout(io.StringIO()):
                build_month.main()
            self.assertEqual([call.args[0] for call in fetch.call_args_list],[day])
            self.assertTrue((root/'data/packages/2026-09-minimal').is_dir())


class PredictionReleaseTests(unittest.TestCase):
    def test_small_verified_cohort_is_not_rejected_for_differing_from_historical_size(self):
        import hashlib
        import json
        import pandas as pd
        import pyarrow as pa
        import pyarrow.parquet as pq
        from processing.month_sources import COVARIATE_SCHEMA
        from symmetry import analyze_path_predictive_value as model
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);package=root/'data/packages/2026-09-minimal'
            report=root/'results/as_overlap_2026-09';report.mkdir(parents=True)
            cohort_path=root/'data/summaries/2026-09/as_overlap_sessions.parquet';cohort_path.parent.mkdir(parents=True)
            files={};cohort=[]
            for i in range(1,31):
                day=f'2026-09-{i:02}';uid=f'test-{i}';d=10.+i;u=3.+i*.5
                row={'day':day,'session_id':uid,'download_mbps':d,'upload_mbps':u,
                     'connection_direction':'download','forward':[1,2,3],'reverse':[3,2,1],
                     'k':3,'nonoverlap_count':0,'shared_count':1,'nonoverlap_ratio':0.}
                cohort.append(row)
                session={'day':day,'session_id':uid,'download_mbps':d,'upload_mbps':u,'analysis_eligible':True,
                         'client_ip':f'endpoint-{i}','download_start':pd.Timestamp(day,tz='UTC').to_pydatetime(),
                         'upload_start':pd.Timestamp(day,tz='UTC').to_pydatetime(),
                         'download_metadata':{},'upload_metadata':{}}
                schema=pa.schema([(k,pa.string() if k in ('day','session_id','client_ip') else pa.bool_() if k=='analysis_eligible' else pa.timestamp('us',tz='UTC') if k.endswith('_start') else pa.struct(COVARIATE_SCHEMA) if k.endswith('_metadata') else pa.float64()) for k in session])
                name=f'sessions/day={day}/data.parquet';path=package/name;path.parent.mkdir(parents=True)
                pq.write_table(pa.Table.from_pylist([session],schema=schema),path)
                files[name]={'bytes':path.stat().st_size,'sha256':model.sha256(path)}
            pd.DataFrame(cohort).to_parquet(cohort_path,index=False)
            manifest=package/'manifest.json';manifest.write_text(json.dumps({'status':'complete','month':'2026-09','days':[f'2026-09-{i:02}' for i in range(1,31)],'files':files}))
            (report/'verification.json').write_text(json.dumps({'sample_sha256':model.sha256(cohort_path)}))
            (report/'report.json').write_text(json.dumps({'source_manifest_sha256':model.sha256(manifest)}))
            with patch.object(model,'ROOT',root):
                frame,provenance=model.load_data()
                self.assertEqual(len(frame),30)
                self.assertEqual(provenance['session_tables_sha256_verified'],30)
                features=model.make_features(frame);target=model.make_targets(frame)
                output=root/'models';output.mkdir()
                predictions,history,choices=model.fit_models(features,target,model.split_masks(frame),output,iterations=3,threads=1)
                self.assertEqual(set(predictions),{'baseline','extended'})
                self.assertEqual(predictions['baseline'].shape,(7,2))
                self.assertEqual(len(history),4)
                self.assertTrue((output/'extended.cbm').exists())


if __name__=='__main__':unittest.main()
