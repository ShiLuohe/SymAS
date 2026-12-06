import datetime as dt
import unittest
from pathlib import Path

import duckdb
import pyarrow as pa

from processing.export_query import SCHEMA
from processing.dataset_config import load_config


class PairingWindowsTest(unittest.TestCase):
    def run_pairs(self,rows):
        base=dt.datetime(2030,1,2,tzinfo=dt.timezone.utc)
        records=[]
        for uid,direction,start,end,client in rows:
            records.append({'uuid':uid,'direction':direction,'start_time':base+dt.timedelta(seconds=start),
                'end_time':base+dt.timedelta(seconds=end),'client_ip':client,'server_ip':'s',
                'throughput_mbps':10})
        c=duckdb.connect();c.register('ndt',pa.Table.from_pylist(records,schema=SCHEMA))
        c.register('anchors',pa.table({'uuid':[r[0] for r in rows if r[1]=='download']}))
        sql=(Path(__file__).resolve().parents[1]/'sql/pair_sessions.sql').read_text()
        c.execute('CREATE TABLE result AS '+sql,load_config()['pairing']).fetchall()
        pairs=c.execute('SELECT download_uuid,upload_uuid FROM result ORDER BY download_uuid').fetchall()
        c.close();return pairs

    def test_inclusive_boundaries_and_just_outside_windows(self):
        rows=[]
        for name,gap,end in [('min',3,3),('max',20,15),('late',20.001,20),('transition',10,4.999)]:
            rows.extend([(name+'d','download',0,end,name),(name+'u','upload',gap,gap+10,name)])
        self.assertEqual(self.run_pairs(rows),[('maxd','maxu'),('mind','minu')])

    def test_mutual_ambiguity_is_rejected_before_anchor_filter(self):
        self.assertEqual(self.run_pairs([
            ('d1','download',0,10,'c'),('d2','download',1,10,'c'),('u','upload',10.1,20,'c')]),[])
        self.assertEqual(self.run_pairs([
            ('d','download',0,10,'c'),('u1','upload',10.1,20,'c'),('u2','upload',14,24,'c')]),[])
