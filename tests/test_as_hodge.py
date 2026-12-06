"""Known Hodge components, clique faces and gauge freedom."""
from pathlib import Path
import sys
import unittest
import numpy as np
from graph.analyze_as_hodge import decompose


def edges(triples):return [{'src_asn':a,'dst_asn':b,'weight_mbps':float(w)} for a,b,w in triples]


class HodgeTests(unittest.TestCase):
    def test_tree_is_pure_gradient(self):
        r=decompose([1,2,3],edges([(1,2,3),(2,3,4)]))
        np.testing.assert_allclose(r['gradient'],[3,4],atol=1e-12)
        np.testing.assert_allclose(r['cyclic'],0,atol=1e-12)
        self.assertEqual(r['summary']['harmonic_dimension'],0)

    def test_triangle_cycle_is_local_curl(self):
        r=decompose([1,2,3],edges([(1,2,1),(2,3,1),(3,1,1)]))
        np.testing.assert_allclose(r['gradient'],0,atol=1e-12)
        np.testing.assert_allclose(r['curl'],1,atol=1e-12)
        np.testing.assert_allclose(r['harmonic'],0,atol=1e-12)
        self.assertEqual(r['summary']['triangle_faces'],1)
        self.assertEqual(r['summary']['curl_rank'],1)

    def test_square_without_diagonals_is_harmonic(self):
        r=decompose([1,2,3,4],edges([(1,2,1),(2,3,1),(3,4,1),(4,1,1)]))
        np.testing.assert_allclose(r['gradient'],0,atol=1e-12)
        np.testing.assert_allclose(r['curl'],0,atol=1e-12)
        np.testing.assert_allclose(r['harmonic'],1,atol=1e-12)
        self.assertEqual(r['summary']['harmonic_dimension'],1)

    def test_dag_triangle_can_still_have_hodge_cyclic_component(self):
        r=decompose([1,2,3],edges([(1,2,1),(2,3,1),(1,3,1)]))
        np.testing.assert_allclose(r['gradient'],[2/3,2/3,4/3],atol=1e-12)
        np.testing.assert_allclose(r['curl'],[1/3,1/3,-1/3],atol=1e-12)
        self.assertEqual(r['summary']['triangle_faces'],1)

    def test_disconnected_component_gauges_and_isolate(self):
        r=decompose([1,2,3,4,5],edges([(1,2,3),(3,4,4)]))
        p=dict(zip(r['asns'],r['potential']))
        self.assertAlmostEqual(p[1]+p[2],0)
        self.assertAlmostEqual(p[3]+p[4],0)
        self.assertAlmostEqual(p[5],0)
        self.assertEqual(r['summary']['weak_components'],3)
        self.assertEqual(r['summary']['gradient_rank'],2)

    def test_dependent_faces_of_tetrahedron(self):
        r=decompose([1,2,3,4],edges([(1,2,1),(1,3,2),(1,4,3),(2,3,4),(2,4,5),(3,4,6)]))
        self.assertEqual(r['summary']['triangle_faces'],4)
        self.assertEqual(r['summary']['curl_rank'],3)
        self.assertEqual(r['summary']['harmonic_dimension'],0)
        np.testing.assert_allclose(r['harmonic'],0,atol=1e-11)
        self.assertLess(r['summary']['checks']['reconstruction_relative_l2'],1e-11)


if __name__=='__main__':unittest.main()
