"""Verify research-critical filtering and unknown-AS handling with literal paths."""
import unittest
from pathlib import Path

import duckdb
import pyarrow as pa

from processing.export_paths_day import SCHEMAS


class LocalAsPathsTest(unittest.TestCase):
    def test_unknown_gap_is_preserved_and_quality_cohorts_stay_distinct(self):
        rows = []
        for uuid, stop, fallback, hops in [
            ('kept', 'REACHES', False, [(1, 1), (1, 5), (None, 4), (1, 5), (2, 5), (2, 5)]),
            ('fallback', 'REACHES', True, [(1, 1), (2, 5)]),
            ('type12', 'REACHES', False, [(1, 1), (2, 12)]),
            ('failed', 'FAILED', False, [(1, 1)]),
            ('empty', 'REACHES', False, []),
        ]:
            rows.append({'uuid': uuid, 'stop_reason': stop, 'is_fallback': fallback,
                         'hops': [{'hop_number': i, 'asn': asn, 'hop_type': kind}
                                  for i, (asn, kind) in enumerate(hops)]})
        con = duckdb.connect()
        con.register('revtr_paths', pa.Table.from_pylist(rows, schema=SCHEMAS['revtr']))
        sql = (Path(__file__).resolve().parents[1] / 'sql/local_revtr_as_paths.sql').read_text()
        result = con.execute(sql)
        columns = [f[0] for f in result.description]
        records = {r['uuid']: r for r in [dict(zip(columns, row)) for row in result.fetchall()]}
        self.assertEqual(set(records), {'kept', 'empty'})
        self.assertEqual(records['kept']['asn_path'], [1, None, 1, 2])
        self.assertEqual(records['kept']['mapped_hop_count'], 5)
        self.assertFalse(records['kept']['all_hops_mapped'])
        self.assertTrue(records['kept']['has_type4'])
        self.assertEqual(records['empty']['asn_path'], [])
        self.assertFalse(records['empty']['all_hops_mapped'])
        con.close()

    def test_absent_ttl_position_becomes_unknown_as_gap(self):
        con=duckdb.connect()
        con.register('trace_paths',pa.Table.from_pylist([
            {'measurement_id':3,'hops':[{'ip':'a','ttl':1},{'ip':'b','ttl':3}]}
        ],schema=SCHEMAS['trace']))
        con.execute("CREATE TABLE revtr_ip_asn AS SELECT * FROM (VALUES ('a',1,1),('b',2,1)) AS v(ip,asn,distinct_asns)")
        sql=(Path(__file__).resolve().parents[1]/'sql/local_trace_as_paths.sql').read_text()
        result=con.execute(sql)
        columns=[f[0] for f in result.description]
        row=dict(zip(columns,result.fetchall()[0]))
        self.assertEqual(row['asn_path'],[1,None,2])
        self.assertTrue(row['has_ttl_gap'])
        self.assertFalse(row['all_hops_mapped'])
        con.close()

    def test_forward_mapping_retains_ambiguous_and_unseen_hops(self):
        con = duckdb.connect()
        con.register('trace_paths', pa.Table.from_pylist([
            {'measurement_id': 1, 'hops': [
                {'ip': 'a', 'ttl': 1}, {'ip': 'a', 'ttl': 2},
                {'ip': 'b', 'ttl': 3}, {'ip': 'a', 'ttl': 4},
                {'ip': 'unseen', 'ttl': 4}]},
            {'measurement_id': 2, 'hops': []},
        ], schema=SCHEMAS['trace']))
        con.execute("CREATE TABLE revtr_ip_asn AS SELECT * FROM (VALUES ('a',1,1), ('b',2,2)) AS v(ip,asn,distinct_asns)")
        sql = (Path(__file__).resolve().parents[1]/'sql/local_trace_as_paths.sql').read_text()
        result=con.execute(sql)
        columns=[f[0] for f in result.description]
        rows={r['measurement_id']:r for r in [dict(zip(columns,row)) for row in result.fetchall()]}
        self.assertEqual(rows[1]['asn_path'],[1,None,1,None])
        self.assertEqual(rows[1]['mapped_hop_count'],3)
        self.assertEqual(rows[1]['ambiguous_hop_count'],1)
        self.assertTrue(rows[1]['has_duplicate_or_missing_ttl'])
        self.assertEqual(rows[2]['hop_count'],0)
        self.assertEqual(rows[2]['asn_path'],[])
        self.assertFalse(rows[2]['all_hops_mapped'])
        con.close()


if __name__ == '__main__':
    unittest.main()
