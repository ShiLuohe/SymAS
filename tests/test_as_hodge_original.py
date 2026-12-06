"""Raw positive reciprocal rates need symmetric/antisymmetric splitting."""
import sys
from pathlib import Path
import unittest
import numpy as np
from graph.analyze_as_hodge_original import run_scope


def pair(a,b,x,y):return {'asn_a':a,'asn_b':b,'rms_ab_mbps':float(x),'rms_ba_mbps':float(y)}


class OriginalHodgeTests(unittest.TestCase):
    def test_single_pair_energy_split_and_reconstruction(self):
        r=run_scope([1,2],[pair(1,2,10,4)])
        self.assertAlmostEqual(r['summary']['original_bidirectional_energy_mbps_squared'],116)
        self.assertAlmostEqual(r['summary']['energy_fractions_original']['symmetric_common'],98/116)
        self.assertAlmostEqual(r['summary']['energy_fractions_original']['gradient'],18/116)
        self.assertLess(r['summary']['reconstruction_max_abs_mbps'],1e-12)

    def test_equal_speeds_are_symmetric_not_asymmetry_cycles(self):
        r=run_scope([1,2],[pair(1,2,10,10)])
        self.assertEqual(r['summary']['energy_fractions_original']['symmetric_common'],1)
        self.assertEqual(r['summary']['zero_difference_pairs_retained'],1)
        np.testing.assert_allclose(r['hodge']['cyclic'],0)

    def test_zero_difference_edge_changes_fit(self):
        pairs=[pair(1,2,10,4),pair(2,3,10,4),pair(1,3,10,10)]
        r=run_scope([1,2,3],pairs)
        np.testing.assert_allclose(r['hodge']['gradient'],[1,1,2],atol=1e-12)
        np.testing.assert_allclose(r['hodge']['curl'],[2,2,-2],atol=1e-12)
        self.assertEqual(r['hodge']['summary']['triangle_faces'],1)


if __name__=='__main__':unittest.main()
