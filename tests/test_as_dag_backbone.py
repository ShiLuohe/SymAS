import sys
from pathlib import Path
import unittest
from graph.analyze_as_dag_backbone import path_scores


class PathScoresTests(unittest.TestCase):
    def test_diamond_counts_all_source_sink_paths_once(self):
        nodes=[{'dag_node_id':i,'topological_index':i} for i in range(4)]
        edges=[{'src_dag_node':a,'dst_dag_node':b} for a,b in [(0,1),(0,2),(1,3),(2,3)]]
        r=path_scores(nodes,edges)
        self.assertEqual(r['total_paths'],2)
        self.assertEqual(r['node_scores'][0]['paths_through'],2)
        self.assertEqual(r['node_scores'][1]['paths_through'],1)
        self.assertTrue(all(e['paths_through']==1 for e in r['edge_scores']))
        self.assertEqual(r['main_path'],[0,1,3])

    def test_multiple_sources_and_alternative_direct_route(self):
        nodes=[{'dag_node_id':i,'topological_index':i} for i in range(4)]
        edges=[{'src_dag_node':a,'dst_dag_node':b} for a,b in [(0,2),(1,2),(0,3),(2,3)]]
        r=path_scores(nodes,edges)
        self.assertEqual(r['total_paths'],3)
        self.assertEqual(r['node_scores'][2]['paths_through'],2)
        self.assertEqual(r['main_path'],[0,2,3])


if __name__=='__main__':unittest.main()
