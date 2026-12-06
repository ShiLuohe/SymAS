"""Temporal holdout, predictor leakage and paired comparison safeguards."""
from pathlib import Path
import sys
import unittest
import numpy as np
import pandas as pd
from symmetry import analyze_path_predictive_value as m
def sample():
    return pd.DataFrame({
        'day':['2026-09-18','2026-09-19','2026-09-23','2026-09-24','2026-09-30'],
        'session_id':['a','b','c','d','e'], 'client_ip':['x','y','z','x','new'],
        'connection_direction':['download']*5,
        'download_start':pd.to_datetime(['2026-09-18T12:00Z']*5),
        'upload_start':pd.to_datetime(['2026-09-18T12:01Z']*5),
        'download_mbps':[100.]*5, 'upload_mbps':[10.]*5,
        'forward':[[1,2,3]]*5, 'reverse':[[3,4,2,1]]*5,
        'k':[4]*5, 'nonoverlap_count':[1]*5, 'shared_count':[1]*5,
        'nonoverlap_ratio':[.5]*5,
        **{f'{d}_{c}':['123']*5 for d in ['download','upload'] for c in m.META_FIELDS}
    })


class PredictionTests(unittest.TestCase):
    def test_chronological_boundaries_and_bad_month(self):
        f=sample(); a,b,c=m.split_masks(f)
        self.assertEqual(np.flatnonzero(a).tolist(),[0])
        self.assertEqual(np.flatnonzero(b).tolist(),[1,2])
        self.assertEqual(np.flatnonzero(c).tolist(),[3,4])
        f.loc[0,'day']='2026-09-18T12:00:00'
        with self.assertRaises(ValueError): m.split_masks(f)
        f.loc[0,'day']='2026-10-01'
        with self.assertRaises(ValueError): m.split_masks(f)

    def test_predictors_do_not_include_outcomes_or_identifiers(self):
        f=sample(); base,ext=m.make_features(f)
        g=f.copy();g['download_mbps']=1e9;g['upload_mbps']=.001
        g['client_ip']='different';g['session_id']='different';g['normalized_gap']=.9
        g['upload_start']=g['download_start']+pd.Timedelta(seconds=20)
        b2,e2=m.make_features(g)
        pd.testing.assert_frame_equal(base,b2);pd.testing.assert_frame_equal(ext,e2)
        self.assertTrue(set(base.columns).issubset(ext.columns))
        self.assertFalse(any('mbps' in c or 'session_id' in c or 'client_ip' in c for c in ext))

    def test_path_direction_normalization(self):
        f=sample();f['reverse']=[[3,2,1]]*5
        _,e=m.make_features(f)
        self.assertTrue((e['path_sequence_equal']==1).all())
        f['reverse']=[[3,4,1]]*5
        _,e=m.make_features(f)
        self.assertTrue((e['path_sequence_equal']==0).all())

    def test_log_targets_and_invalid_rates(self):
        f=sample();y=m.make_targets(f)
        np.testing.assert_allclose(y[:,0]-y[:,1],np.log(10))
        f.loc[0,'upload_mbps']=0
        with self.assertRaises(ValueError):m.make_targets(f)

    def test_unseen_ip_uses_all_final_training_and_rejects_missing(self):
        f=sample();f.loc[3,'client_ip']='z'  # Seen only on a validation date.
        self.assertEqual(m.new_endpoint_mask(f.iloc[:3],f.iloc[3:]).tolist(),[False,True])
        f.loc[4,'client_ip']=None
        self.assertEqual(m.new_endpoint_mask(f.iloc[:3],f.iloc[3:]).tolist(),[False,False])

    def test_original_cohort_digest_must_match(self):
        m.verify_cohort_digest('abc',{'sample_sha256':'abc'})
        with self.assertRaises(ValueError):
            m.verify_cohort_digest('altered',{'sample_sha256':'abc'})

    def test_identical_models_have_zero_paired_improvement(self):
        y=np.array([[1.,2.],[3.,4.],[2.,5.]])
        p=y+.1
        r=m.paired_comparison(y,p,p,np.array(['a','a','b']),draws=100)
        for row in r:
            self.assertAlmostEqual(row['mae_improvement_pct'],0)
            np.testing.assert_allclose(row['mae_improvement_pct_ci95'],[0,0])


if __name__=='__main__':unittest.main()
