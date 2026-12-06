"""RMS accumulation, route-direction assignment, and restart safety."""
import math
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

import duckdb
import pyarrow.parquet as pq

from graph import build_as_rms_graph as graph
class RmsGraphTests(unittest.TestCase):
    def test_observed_only_direction_and_session_dedup(self):
        c=duckdb.connect()
        c.execute('''CREATE TABLE s(session_id VARCHAR,analysis_eligible BOOLEAN,
            download_mbps DOUBLE,upload_mbps DOUBLE)''')
        c.execute("INSERT INTO s VALUES ('s',TRUE,3,12),('invalid',TRUE,0,5)")
        c.execute('''CREATE TABLE p(session_id VARCHAR,connection_direction VARCHAR,
            direction VARCHAR,path_id VARCHAR,asn_path BIGINT[],association_checks_pass BOOLEAN)''')
        c.execute("""INSERT INTO p VALUES
            ('s','download','server_to_client','a',[1,2,3,4],TRUE),
            ('s','upload','server_to_client','b',[1,2,3,4],TRUE),
            ('s','upload','client_to_server','c',[4,3,NULL,2,5],TRUE),
            ('s','download','client_to_server','d',[88,89],TRUE),
            ('s','download','client_to_server','e',[88,90],TRUE),
            ('invalid','download','server_to_client','f',[100,101],TRUE)""")
        nodes,rows,stats=graph.aggregate_day(c)
        edges={(r['src_asn'],r['dst_asn']):r for r in rows}
        self.assertEqual(set(edges),{(1,2),(2,3),(3,4),(4,3),(2,5)})
        self.assertEqual(edges[1,2]['sum_sq'],9)
        self.assertEqual(edges[1,2]['sample_count'],1)
        self.assertEqual(edges[4,3]['sum_sq'],144)
        self.assertEqual(edges[4,3]['upload_count'],1)
        self.assertEqual(set(nodes),{1,2,3,4,5})
        self.assertEqual(stats['samples'],5)
        c.close()

    def test_online_update_rms_and_idempotent_batches(self):
        with tempfile.TemporaryDirectory() as tmp:
            db=graph.open_store(Path(tmp)/'graph.sqlite',{'version':1})
            row=lambda value:{'src_asn':1,'dst_asn':2,'sum_sq':value*value,
                               'sample_count':1,'download_count':1,'upload_count':0}
            self.assertTrue(graph.apply_batch(db,'2026-09-01','one',[1,2,9],[row(3)],{}))
            self.assertFalse(graph.apply_batch(db,'2026-09-01','one',[1,2,9],[row(3)],{}))
            self.assertTrue(graph.apply_batch(db,'2026-09-02','two',[1,2],[row(4)],{}))
            ss,n=db.execute('SELECT sum_sq,sample_count FROM edges').fetchone()
            self.assertEqual((ss,n),(25,2))
            self.assertAlmostEqual(math.sqrt(ss/n),math.sqrt(12.5))
            self.assertEqual(db.execute('SELECT count(*) FROM nodes').fetchone()[0],3)
            self.assertEqual(db.execute('SELECT count(*) FROM edges WHERE src_asn=2').fetchone()[0],0)
            snapshot=graph.export_graph(db,Path(tmp))
            self.assertEqual(snapshot['samples'],2)
            edge=pq.ParquetFile(Path(tmp)/'edges.parquet').read().to_pylist()[0]
            self.assertAlmostEqual(edge['weight_mbps'],math.sqrt(12.5))
            self.assertEqual(edge['sum_sq'],25)
            with self.assertRaises(ValueError):graph.apply_batch(db,'2026-09-01','changed',[],[],{})
            db.close()

    def test_sql_failure_rolls_back_nodes_and_earlier_edge(self):
        with tempfile.TemporaryDirectory() as tmp:
            db=graph.open_store(Path(tmp)/'graph.sqlite',{})
            rows=[{'src_asn':1,'dst_asn':2,'sum_sq':9.,'sample_count':1,'download_count':1,'upload_count':0},
                  {'src_asn':2,'dst_asn':99,'sum_sq':9.,'sample_count':1,'download_count':1,'upload_count':0}]
            with self.assertRaises(sqlite3.IntegrityError):
                graph.apply_batch(db,'2026-09-01','one',[1,2],rows,{})
            for table in ['nodes','edges','batches']:
                self.assertEqual(db.execute('SELECT count(*) FROM '+table).fetchone()[0],0)
            db.close()
            with self.assertRaises(ValueError):graph.open_store(Path(tmp)/'graph.sqlite',{'version':2})

    def test_bad_batch_rolls_back_all_updates(self):
        with tempfile.TemporaryDirectory() as tmp:
            db=graph.open_store(Path(tmp)/'graph.sqlite',{})
            rows=[{'src_asn':1,'dst_asn':2,'sum_sq':9.,'sample_count':1,'download_count':1,'upload_count':0},
                  {'src_asn':2,'dst_asn':3,'sum_sq':float('inf'),'sample_count':1,'download_count':1,'upload_count':0}]
            with self.assertRaises(ValueError):graph.apply_batch(db,'2026-09-01','one',[1,2,3],rows,{})
            self.assertEqual(db.execute('SELECT count(*) FROM edges').fetchone()[0],0)
            self.assertEqual(db.execute('SELECT count(*) FROM nodes').fetchone()[0],0)
            self.assertEqual(db.execute('SELECT count(*) FROM batches').fetchone()[0],0)
            db.close()


if __name__=='__main__':unittest.main()
