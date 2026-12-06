"""Projection, random-null semantics, Monte Carlo tails and multiplicity."""
from pathlib import Path
import sys,unittest,itertools
import numpy as np
from graph import analyze_as_random_control as m
class RandomControlTests(unittest.TestCase):
    def test_tree_has_full_gradient_for_every_orientation(self):
        B=np.array([[1.,-1.,0],[0,1,-1.]])
        bases=m.projection_bases(B,np.zeros((0,2)))
        flips=np.array(list(itertools.product([-1,1],repeat=2)))
        energy=m.hodge_fractions(flips*np.array([3.,5.]),bases)
        np.testing.assert_allclose(energy[:,0],1,atol=1e-12)
        np.testing.assert_allclose(energy[:,1:],0,atol=1e-12)

    def test_triangle_exact_random_mean_matches_analytical(self):
        B=np.array([[1.,-1,0],[0,1,-1],[1,0,-1.]])
        C=np.array([[1.,1.,-1.]])
        bases=m.projection_bases(B,C)
        flips=np.array(list(itertools.product([-1,1],repeat=3)))
        fractions=m.hodge_fractions(flips,bases)
        expected=m.analytical_expectation(np.ones(3),bases)
        np.testing.assert_allclose(fractions.mean(axis=0),expected,atol=1e-12)
        np.testing.assert_allclose(expected,[2/3,1/3,0],atol=1e-12)
        np.testing.assert_allclose(m.hodge_fractions(np.array([[1.,1.,-1.]]),bases),[[0,1,0]],atol=1e-12)

    def test_unequal_magnitudes_weight_bridge_leverage(self):
        B=np.array([[1.,-1,0,0],[0,1,-1,0],[1,0,-1,0],[0,0,1,-1.]])
        C=np.array([[1.,1.,-1.,0]])
        bases=m.projection_bases(B,C)
        y=np.array([1.,2.,3.,10.])
        expected=m.analytical_expectation(y,bases)
        # Triangle leverage2/3 versus bridge leverage1; energies14 and100.
        np.testing.assert_allclose(expected,[(14*2/3+100)/114,(14/3)/114,0],atol=1e-12)
        flips=np.array(list(itertools.product([-1,1],repeat=4)))
        np.testing.assert_allclose(m.hodge_fractions(flips*y,bases).mean(axis=0),expected,atol=1e-12)

    def test_shared_flip_preserves_every_temporal_sign_pattern(self):
        y=np.array([[2.,0,-3,4],[3.,0,4,2],[-4.,0,2,3]])
        f=np.array([-1,1,-1,1])
        self.assertEqual(m.temporal_agreements(y),m.temporal_agreements(y*f))
        self.assertNotEqual(m.temporal_agreements(y),m.temporal_agreements(y*np.array([[1,1,1,1],[-1,1,1,1],[1,1,1,1]])))

    def test_monte_carlo_ties_do_not_fake_significance(self):
        r=m.null_summary(1.,np.ones(100))
        self.assertEqual(r['p_two_sided'],1.)
        self.assertEqual(r['p_lower'],1.)
        self.assertEqual(r['p_upper'],1.)
        r=m.null_summary(2.,np.zeros(9))
        self.assertEqual(r['p_two_sided'],.2)

    def test_holm_is_order_independent_and_monotone(self):
        np.testing.assert_allclose(m.holm_adjust([.01,.04,.03]),[.03,.06,.06])
        np.testing.assert_allclose(m.holm_adjust([1.,0.,.5]),[1.,0.,1.])

    def test_scc_ignores_numerical_closing_arc_for_both_real_and_null(self):
        src=np.array([0,1,2]);dst=np.array([1,2,0])
        self.assertEqual(m.directed_stats(3,src,dst,np.array([10.,10.,1e-12]))['largest_scc_nodes'],1)
        self.assertEqual(m.directed_stats(3,src,dst,np.array([10.,10.,1.]))['largest_scc_nodes'],3)

    def test_zero_flow_cannot_produce_an_energy_fraction(self):
        b=m.projection_bases(np.array([[1.,-1.]]),np.zeros((0,1)))
        with self.assertRaises(ValueError):m.hodge_fractions(np.zeros((1,1)),b)


if __name__=='__main__':unittest.main()
