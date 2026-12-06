"""Graph construction must preserve missing-AS barriers and isolated nodes."""
import sys
import unittest
from pathlib import Path
from contextlib import redirect_stdout
import io
import json
import tempfile
from unittest.mock import patch

import duckdb
import numpy as np

from graph import analyze_as_graph as graph
class GraphTests(unittest.TestCase):
    def test_unknown_and_special_asns_are_barriers(self):
        c=duckdb.connect()
        c.execute('CREATE TABLE cohort_paths(cohort VARCHAR,session_id VARCHAR,path_id VARCHAR,direction VARCHAR,asn_path BIGINT[],head_asn_inferred BIGINT)')
        c.execute("INSERT INTO cohort_paths VALUES ('test','s','p','server_to_client',[10,20,NULL,30,23456,40,40,50],NULL)")
        graph.create_adjacencies(c)
        self.assertEqual(c.execute('SELECT u,v FROM adjacencies ORDER BY position').fetchall(),[(10,20),(40,50)])
        c.close()

    def test_csr_components_preserve_isolates_and_no_self_edges(self):
        asns,indptr,indices,labels,stats=graph.make_csr([10,20,30,40],[(10,20),(20,30)])
        self.assertEqual(asns.tolist(),[10,20,30,40])
        self.assertEqual(len(indices),4)
        self.assertEqual(stats['components'],2)
        self.assertEqual(stats['largest_component_nodes'],3)
        self.assertEqual(stats['isolated_nodes'],1)
        self.assertEqual(labels[0],labels[2])
        self.assertNotEqual(labels[0],labels[3])
        self.assertEqual(np.diff(indptr).tolist(),[1,2,1,0])

    def test_empty_graph(self):
        *_,stats=graph.make_csr([],[])
        self.assertEqual(stats['components'],0)
        self.assertEqual(stats['density'],0)

    def test_asn_filter_matches_sql(self):
        c=duckdb.connect()
        c.execute('CREATE MACRO usable_asn(x) AS '+graph.USABLE_ASN_SQL)
        for value in [None,0,23456,64496,64512,65535,65536,70000,4200000000,4294967295,-1]:
            self.assertFalse(c.execute('SELECT coalesce(usable_asn(?),FALSE)',[value]).fetchone()[0])
        for value in [1,64495,131072,4000000000]:
            self.assertTrue(c.execute('SELECT usable_asn(?)',[value]).fetchone()[0])
        c.close()

    def test_complete_month_exports_and_excludes_ambiguous_paths(self):
        # Exercise every day and all output formats with a tiny, fully hashed package.
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);package=root/'package';package.mkdir()
            config={key:{} for key in ['pairing','revtr','association','paths']}
            days=[f'2026-02-{i:02d}' for i in range(1,29)]
            manifest={'month':'2026-02','status':'complete','days':days,'files':{},'config':config}
            c=duckdb.connect()
            for day in days:
                sp=package/'sessions'/f'day={day}'/'data.parquet'
                pp=package/'paths'/f'day={day}'/'data.parquet'
                source=package/'audit'/f'day={day}'/'source_manifest.json'
                for path in [sp,pp,source]:path.parent.mkdir(parents=True,exist_ok=True)
                c.execute('''COPY (SELECT 's' session_id,TRUE analysis_eligible,
                    {'client_asn':10,'server_asn':30,'client_network_missing':NULL::BOOLEAN,'server_network_missing':NULL::BOOLEAN} download_metadata,
                    {'client_asn':10,'server_asn':30,'client_network_missing':NULL::BOOLEAN,'server_network_missing':NULL::BOOLEAN} upload_metadata)
                    TO ? (FORMAT PARQUET)''',[str(sp)])
                c.execute('''COPY (SELECT 's' session_id,'download' connection_direction,
                    'server_to_client' direction,'p' path_id,[10,NULL,20,30] asn_path,
                    TRUE association_checks_pass,FALSE fully_mapped,TRUE reaches_endpoint,NULL::BIGINT head_asn_inferred
                    UNION ALL SELECT 's','upload','server_to_client','q',[99,98],TRUE,TRUE,TRUE,NULL
                    UNION ALL SELECT 's','upload','server_to_client','r',[99,97],TRUE,TRUE,TRUE,NULL)
                    TO ? (FORMAT PARQUET)''',[str(pp)])
                source.write_text(json.dumps({'config':config}))
                for path in [sp,pp,source]:
                    manifest['files'][str(path.relative_to(package))]={'bytes':path.stat().st_size,'sha256':graph.sha256(path)}
            c.close()
            (package/'manifest.json').write_text(json.dumps(manifest))
            argv=['analyze_as_graph.py','--month','2026-02','--package',str(package)]
            with patch.object(graph,'ROOT',root),patch.object(sys,'argv',argv),redirect_stdout(io.StringIO()):
                graph.main()
            result=json.loads((root/'results/as_graph_2026-02/report.json').read_text())
            stats=result['graphs'][graph.MAIN]
            self.assertEqual((stats['nodes'],stats['undirected_edges'],stats['components']),(3,1,2))
            self.assertEqual(result['graphs']['eligible_complete_unique']['nodes'],0)
            self.assertEqual(result['eligible_ndt_endpoint_asns'],2)
            self.assertTrue((root/'results/as_graph_2026-02/adjacency_csr.npz').exists())


if __name__=='__main__':unittest.main()
