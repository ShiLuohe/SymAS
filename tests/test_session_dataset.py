import unittest

from processing.session_dataset import linear_forward_path, collapse_asns, observation
from processing.dataset_config import load_config


class PathParsingTest(unittest.TestCase):
    def test_paired_revtr_head_fills_only_source_and_collapses_same_as(self):
        raw={'uuid':'u','metadata_uuid':'u','src':'s','dst':'c','firsthop':1,
             'nodes':[{'ip':'r','links':[{'steps':[{'ip':'c'}]}]}]}
        donor={'asn':20,'server_ips':['proxy']}
        result=observation(raw,{'r':20},load_config(),False,donor)
        self.assertEqual(result['asn_path'],[20,None])
        self.assertEqual(result['mapped_hop_count'],2)
        self.assertFalse(result['fully_mapped'])
        self.assertEqual(result['head_asn_inference'],'paired_revtr_site_proxy')
        self.assertEqual(result['head_asn_donor_ips'],['proxy'])
        self.assertEqual(result['head_asn_inferred'],20)

    def test_head_inference_respects_proxy_policy_and_existing_labels(self):
        raw={'uuid':'u','metadata_uuid':'u','src':'s','dst':'c','firsthop':1,
             'nodes':[{'ip':'r','links':[{'steps':[{'ip':'c'}]}]}]}
        config=load_config();config['association']['allow_revtr_site_proxy']=False
        result=observation(raw,{'r':20,'c':10},config,False,{'asn':30,'server_ips':['proxy']})
        self.assertEqual(result['asn_path'],[None,20,10])
        self.assertIsNone(result['head_asn_inferred'])
        result=observation(raw,{'r':20,'c':10},config,False,{'asn':30,'server_ips':['s']})
        self.assertEqual(result['asn_path'],[30,20,10])
        self.assertTrue(result['fully_mapped'])
        result=observation(raw,{'s':40,'r':20,'c':10},config,False,{'asn':30,'server_ips':['s']})
        self.assertEqual(result['asn_path'],[40,20,10])
        self.assertIsNone(result['head_asn_inferred'])

    def test_duplicate_flow_edges_do_not_create_a_false_branch(self):
        raw={'src':'s','dst':'c','firsthop':1,'nodes':[
            {'ip':'r','links':[{'steps':[{'ip':'c'}]},{'steps':[{'ip':'c'}]}]}]}
        result=linear_forward_path(raw,512)
        self.assertEqual(result['ip_path'],['s','r','c'])
        self.assertTrue(result['is_linear'])
        self.assertTrue(result['reaches_endpoint'])

    def test_branch_is_flagged_instead_of_selecting_a_route(self):
        raw={'src':'s','dst':'c','firsthop':1,'nodes':[
            {'ip':'r','links':[{'steps':[{'ip':'a'}]},{'steps':[{'ip':'b'}]}]}]}
        result=linear_forward_path(raw,512)
        self.assertFalse(result['is_linear'])
        self.assertEqual(result['parse_status'],'branched_graph')

    def test_missing_first_hops_and_asn_gaps_are_preserved(self):
        raw={'src':'s','dst':'c','firsthop':3,'nodes':[{'ip':'r','links':[{'steps':[{'ip':'c'}]}]}]}
        self.assertEqual(linear_forward_path(raw,512)['ip_path'],['s',None,'r','c'])
        self.assertEqual(collapse_asns([1,1,None,1,2,2]),[1,None,1,2])

    def test_empty_and_cyclic_graphs_do_not_become_complete_paths(self):
        self.assertFalse(linear_forward_path({'nodes':[]},512)['is_linear'])
        raw={'src':'s','dst':'c','firsthop':1,'nodes':[
            {'ip':'s','links':[{'steps':[{'ip':'r'}]}]},
            {'ip':'r','links':[{'steps':[{'ip':'s'}]}]}]}
        result=linear_forward_path(raw,512)
        self.assertFalse(result['is_linear'])
        self.assertFalse(result['reaches_endpoint'])
