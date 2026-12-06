"""Antisymmetric cancellation, directed cycles and the two notions of a root."""
import sys
import unittest
from pathlib import Path
from graph import build_as_residual_graph as g
class ResidualGraphTests(unittest.TestCase):
    def test_cancel_reverse_equal_and_missing_preserve_nodes(self):
        pairs=[{'asn_a':1,'asn_b':2,'rms_ab_mbps':10.,'rms_ba_mbps':3.,'count_ab':26,'count_ba':30},
               {'asn_a':2,'asn_b':3,'rms_ab_mbps':2.,'rms_ba_mbps':8.,'count_ab':30,'count_ba':30},
               {'asn_a':4,'asn_b':5,'rms_ab_mbps':4.,'rms_ba_mbps':4.,'count_ab':26,'count_ba':26}]
        nodes,edges,summary=g.make_residual(pairs)
        self.assertEqual(nodes,[1,2,3,4,5])
        self.assertEqual([(r['src_asn'],r['dst_asn'],r['weight_mbps']) for r in edges],[(1,2,7.),(3,2,6.)])
        self.assertEqual(summary['equal_speed_pairs_removed'],1)
        result,rows,_,_=g.analyze_graph(nodes,edges)
        scores={r['asn']:r['net_out_mbps'] for r in rows}
        self.assertEqual(scores,{1:7.,2:-13.,3:6.,4:0.,5:0.})
        self.assertEqual(result['weak_components'],3)
        self.assertEqual(result['global_reaching_roots'],[])

    def test_cycle_can_have_reaching_roots_without_zero_indegree(self):
        edges=[{'src_asn':a,'dst_asn':b,'weight_mbps':w} for a,b,w in [(1,2,3.),(2,3,3.),(3,1,3.),(3,4,1.)]]
        result,rows,_,_=g.analyze_graph([1,2,3,4],edges)
        self.assertTrue(result['has_directed_cycle'])
        self.assertEqual(result['cyclic_sccs'],1)
        self.assertEqual(result['zero_indegree_nodes'],[])
        self.assertEqual(result['global_reaching_roots'],[1,2,3])
        self.assertEqual(result['global_reachable_sinks'],[4])
        self.assertEqual(result['undirected_cycle_rank'],1)
        self.assertEqual(result['example_directed_cycle'][0],result['example_directed_cycle'][-1])

    def test_dag_root_and_isolate(self):
        edges=[{'src_asn':a,'dst_asn':b,'weight_mbps':1.} for a,b in [(1,2),(1,3),(2,4),(3,4)]]
        result,_,_,_=g.analyze_graph([1,2,3,4],edges)
        self.assertFalse(result['has_directed_cycle'])
        self.assertEqual(result['global_reaching_roots'],[1])
        self.assertEqual(result['global_reachable_sinks'],[4])
        self.assertEqual(result['undirected_cycle_rank'],1)
        result,_,_,_=g.analyze_graph([1,2,3,4,5],edges)
        self.assertEqual(result['global_reaching_roots'],[])
        self.assertEqual(result['largest_weak_component_reaching_roots'],[1])


if __name__=='__main__':unittest.main()
