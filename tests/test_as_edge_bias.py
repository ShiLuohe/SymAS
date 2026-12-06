"""Upper-quartile selection must handle ties and avoid duplicate reverse pairs."""
import sys
import unittest
from pathlib import Path

from graph import analyze_as_edge_bias as analysis
class EdgeBiasTests(unittest.TestCase):
    def test_cutoff_ties_and_reverse_pair_dedup(self):
        edges=[{'src_asn':1,'dst_asn':2,'sample_count':100,'weight_mbps':30.},
               {'src_asn':2,'dst_asn':1,'sample_count':100,'weight_mbps':10.},
               {'src_asn':3,'dst_asn':4,'sample_count':1,'weight_mbps':5.},
               {'src_asn':4,'dst_asn':3,'sample_count':1,'weight_mbps':5.}]
        pairs,selection=analysis.select_pairs(edges,.25)
        self.assertEqual(selection['target_edges'],1)
        self.assertEqual(selection['selected_edges'],2)
        self.assertEqual(selection['count_cutoff'],100)
        self.assertEqual(len(pairs),1)
        pair=pairs[0]
        self.assertTrue(pair['both_high_count'])
        self.assertEqual(pair['absolute_gap_mbps'],20)
        self.assertEqual(pair['normalized_gap'],.5)
        self.assertEqual(pair['speed_factor'],3)

    def test_missing_and_low_count_reverse_are_separate(self):
        edges=[{'src_asn':1,'dst_asn':2,'sample_count':100,'weight_mbps':20.},
               {'src_asn':2,'dst_asn':1,'sample_count':1,'weight_mbps':10.},
               {'src_asn':3,'dst_asn':4,'sample_count':200,'weight_mbps':15.},
               {'src_asn':5,'dst_asn':6,'sample_count':2,'weight_mbps':5.}]
        pairs,selection=analysis.select_pairs(edges,.5)
        self.assertEqual(selection['selected_edges_missing_reverse'],1)
        self.assertEqual(len(pairs),1)
        self.assertFalse(pairs[0]['both_high_count'])
        self.assertEqual(pairs[0]['min_count'],1)
        self.assertEqual(len(analysis.summarize([])['quantiles']),0)

    def test_summary_is_pair_weighted_and_zero_bias_is_preserved(self):
        edges=[{'src_asn':1,'dst_asn':2,'sample_count':1000,'weight_mbps':10.},
               {'src_asn':2,'dst_asn':1,'sample_count':1000,'weight_mbps':10.},
               {'src_asn':3,'dst_asn':4,'sample_count':10,'weight_mbps':30.},
               {'src_asn':4,'dst_asn':3,'sample_count':10,'weight_mbps':10.}]
        pairs,_=analysis.select_pairs(edges,1.)
        summary=analysis.summarize(pairs)
        self.assertEqual(summary['pairs'],2)
        self.assertEqual(summary['quantiles']['normalized_gap']['p50'],.25)
        self.assertEqual(summary['quantiles']['speed_factor']['p50'],2.)


if __name__=='__main__':unittest.main()
