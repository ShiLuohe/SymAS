"""Condensation must preserve membership, cross-edge weights and internal evidence."""
from pathlib import Path
import sys
import unittest
from graph.condense_as_residual import condense


class CondensationTests(unittest.TestCase):
    def test_largest_component_and_parallel_cross_edges(self):
        nodes=[{'asn':a,'weak_component':w,'strong_component':s} for a,w,s in
               [(1,0,0),(2,0,0),(3,0,1),(4,0,2),(5,1,3)]]
        edges=[{'src_asn':a,'dst_asn':b,'weight_mbps':v} for a,b,v in
               [(1,2,2.),(2,1,3.),(1,3,4.),(2,3,5.),(3,4,6.)]]
        result=condense(nodes,edges)
        self.assertEqual(result['summary']['dag_nodes'],3)
        self.assertEqual(result['summary']['dag_edges'],2)
        self.assertEqual(result['summary']['internal_edges_removed'],2)
        self.assertEqual(len(result['membership']),4)
        self.assertEqual(len(result['original_edges']),5)
        first=result['edges'][0]
        self.assertEqual((first['weight_sum_mbps'],first['original_edge_count']),(9.,2))
        self.assertEqual(result['summary']['longest_path_edges'],2)
        self.assertEqual(result['nodes'][0]['members'],[1,2])

    def test_all_internal_edges_become_single_dag_node(self):
        nodes=[{'asn':a,'weak_component':0,'strong_component':0} for a in [1,2,3]]
        edges=[{'src_asn':a,'dst_asn':b,'weight_mbps':1.} for a,b in [(1,2),(2,3),(3,1)]]
        r=condense(nodes,edges)
        self.assertEqual(r['summary']['dag_nodes'],1)
        self.assertEqual(r['summary']['dag_edges'],0)
        self.assertEqual(r['summary']['source_nodes'],1)
        self.assertEqual(r['summary']['sink_nodes'],1)
        self.assertEqual(r['summary']['longest_path_edges'],0)


if __name__=='__main__':unittest.main()
