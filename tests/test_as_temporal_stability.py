"""Time bins, pooled RMS, common coverage and stable ranking definitions."""
from pathlib import Path
import sys,unittest,tempfile
import numpy as np
from graph import analyze_as_temporal_stability as m
def arc(a,b,ss,n=26):
    return dict(src_asn=a,dst_asn=b,sum_sq=ss,sample_count=n,download_count=n,upload_count=0)


def pair(a,b,x,y,n=26):
    return dict(asn_a=a,asn_b=b,rms_ab_mbps=x,rms_ba_mbps=y,count_ab=n,count_ba=n)


class TemporalTests(unittest.TestCase):
    def test_ten_day_boundaries(self):
        self.assertEqual([m.period_index(f'2026-09-{d:02}') for d in [1,10,11,20,21,30]],[0,0,1,1,2,2])
        for bad in ['2026-08-31','2026-09-31','2026-09-11T12:00:00']:
            with self.assertRaises(ValueError):m.period_index(bad)

    def test_pool_uses_squares_and_counts_not_mean_rms(self):
        rows=m.pool_edges([[arc(1,2,9,1)],[arc(1,2,32,2)]])
        self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['sample_count'],3)
        self.assertAlmostEqual(rows[0]['weight_mbps'],np.sqrt(41/3))
        self.assertEqual(rows[0]['download_count'],3)

    def test_missing_reverse_is_not_zero_speed(self):
        rows=m.pool_edges([[arc(1,2,26*100)]])
        self.assertEqual(m.qualifying_pairs(rows,26),{})

    def test_common_panel_requires_all_six_counts(self):
        graphs=[]
        for i in range(3):
            graphs.append(m.qualifying_pairs([arc(1,2,2600),arc(2,1,650),
                arc(2,3,2600),arc(3,2,25*25,25 if i==1 else 26)],26))
        self.assertEqual(m.common_pair_keys(graphs),[(1,2)])

    def test_zero_difference_is_tie_not_reversal(self):
        a={(1,2):pair(1,2,10,5),(2,3):pair(2,3,4,4),(3,4):pair(3,4,3,5)}
        b={(1,2):pair(1,2,8,4),(2,3):pair(2,3,4,5),(3,4):pair(3,4,7,2)}
        r=m.compare_pairs(a,b)
        self.assertEqual(r['pairs'],3)
        self.assertEqual(r['direction_resolved_pairs'],2)
        self.assertEqual(r['same_direction_pairs'],1)
        self.assertEqual(r['opposite_direction_pairs'],1)
        self.assertEqual(r['tie_in_either_period_pairs'],1)
        self.assertEqual(r['direction_agreement'],.5)

    def test_artifact_inventory_excludes_manifest_on_rerun(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            (root/'manifest.json').write_text('old manifest')
            (root/'edges.parquet').write_text('snapshot')
            self.assertEqual(m.artifact_files(root),[root/'edges.parquet'])

    def test_tiny_closing_edge_does_not_survive_scc_sensitivity(self):
        e=[dict(src_asn=1,dst_asn=2,weight_mbps=10.,normalized_gap=.2),
           dict(src_asn=2,dst_asn=3,weight_mbps=10.,normalized_gap=.2),
           dict(src_asn=3,dst_asn=1,weight_mbps=1e-12,normalized_gap=1e-14)]
        r=m.structure_sensitivity([1,2,3],e)
        self.assertEqual(r['numerical_ties_removed']['largest_strong_component_nodes'],1)
        self.assertEqual(r['numerical_ties_removed']['nodes'],3)
        self.assertEqual(r['numerical_ties_removed']['edges'],2)
        self.assertFalse(r['numerical_ties_removed']['has_directed_cycle'])

    def test_fixed_degree_counts_zero_pairs_and_conserves_divergence(self):
        p={(1,2):pair(1,2,10,5),(1,3):pair(1,3,4,4)}
        rows={r['asn']:r for r in m.fixed_node_scores(p)}
        self.assertEqual(rows[1]['fixed_degree'],2)
        self.assertEqual(rows[1]['net_per_fixed_edge_mbps'],2.5)
        self.assertEqual(rows[2]['net_per_fixed_edge_mbps'],-5)
        self.assertAlmostEqual(sum(r['net_out_mbps'] for r in rows.values()),0)


if __name__=='__main__':unittest.main()
