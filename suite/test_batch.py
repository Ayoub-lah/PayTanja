"""Tests SQLite hors Spark et sans réseau."""
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
import json
import sys
import subprocess

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"spark"/"jobs"))
from suite.local_batch import database,process,deserialize_state,decode_payment


def payment(i,amount=250,card="C0100"):
    return SimpleNamespace(tx_id=str(i),ms=1800000000000+i*5000,
        carte_id=card,montant=Decimal(amount),ville="Tanger",moyenne=Decimal(350))


class BatchTests(unittest.TestCase):
    def test_grouped(self):
        import base64
        from unittest.mock import Mock
        from suite.local_batch import publish_batch
        sender=Mock()
        send=lambda alerts: publish_batch(sender,None,"demo",alerts)
        send([])
        sender.publish.assert_not_called()
        rows=[dict(tx_id=k,ville="Tanger\nNord") for k in ["x\t1","É\n2"]]
        sender.publish.return_value=2
        send(rows)
        encoded=sender.publish.call_args.args[2]
        self.assertEqual([(base64.b64decode(k).decode(),json.loads(v))
                          for k,v in (line.split("\t") for line in encoded.splitlines())],
                         [(row["tx_id"],row) for row in rows])
        sender.publish.return_value=1
        with self.assertRaises(RuntimeError):
            send(rows)
        sender.publish.side_effect=IOError("Kafka")
        with self.assertRaises(IOError):
            process(self.db,0,[payment(1,4000)],send)
        self.assertEqual(self.db.execute("SELECT batch FROM progress").fetchone(),(-1,))

    def test_five_minutes(self):
        from suite.scenario import ordinary_card
        means={f"C{i:04d}":Decimal(350) for i in range(1,501)}
        wanted=set()
        for batch in range(250):
            rows=[]
            for pos in range(batch*30,(batch+1)*30):
                block,i=divmod(pos,300)
                card=ordinary_card(pos) if i%12 else f"C{block+1:04d}"
                tx=payment(pos,4000 if i%12==1 else 250,card)
                tx.ms=1800000000000+pos*40
                if i%12==1: wanted.add(f"{pos}:montant_anormal")
                if i%12==0 and i>=60: wanted.add(f"{pos}:rafale")
                rows.append(tx)
            process(self.db,batch,rows,self.alerts.extend,means)
        self.assertEqual(len(self.alerts),1125)
        self.assertEqual({a["alerte_id"] for a in self.alerts},wanted)

    def test_crash_after_ack_before_commit(self):
        # Le fichier simule une publication durable, sans contacter Kafka.
        self.db.close()
        self.db=database(self.path,compact=True)
        self.db.execute("CREATE TABLE offsets(part INTEGER PRIMARY KEY,next INTEGER)")
        process(self.db,0,[payment(i) for i in range(5)],self.alerts.extend,offsets={3:5})
        self.db.close()
        ack=Path(self.path).with_suffix(".ack")
        child="""import os, sys, json
from pathlib import Path
from suite.test_batch import database, process, payment
db=database(sys.argv[1],compact=True)
def publish(alerts):
    with Path(sys.argv[2]).open("w") as out:
        json.dump(alerts,out)
        out.flush()
        os.fsync(out.fileno())
    os._exit(42)
process(db,1,[payment(5)],publish,offsets={3:6})
"""
        result=subprocess.run([sys.executable,"-B","-c",child,str(Path(self.path).resolve()),
                               str(ack.resolve())],cwd=Path(__file__).resolve().parents[1],timeout=20)
        self.assertEqual(result.returncode,42)
        first,=json.loads(ack.read_text())
        self.db=database(self.path,compact=True)
        self.assertEqual(dict(self.db.execute("SELECT * FROM offsets")),{3:5})
        self.assertEqual(self.db.execute("SELECT batch FROM progress").fetchone(),(0,))
        for _ in range(2):
            process(self.db,1,[payment(5)],self.alerts.extend,offsets={3:6})
        replay,=self.alerts
        self.assertEqual(replay["alerte_id"],first["alerte_id"])
        self.assertEqual(replay["nb_transactions_60s"],6)
        self.assertEqual(dict(self.db.execute("SELECT * FROM offsets")),{3:6})

    def test_decode(self):
        data=dict(carte_id="C0100",tx_id="u",commercant_id="M0001",devise="MAD",
                  montant=3500.01,latitude=35.7,longitude=-5.8,ville="Tanger",
                  ts="2026-12-17T00:00:00.123Z")
        def parse(**kw):
            return decode_payment(b"C0100",json.dumps({**data,**kw}).encode(),["Tanger"])
        tx=parse()
        self.assertEqual(tx.montant,Decimal("3500.01"))
        self.assertEqual(tx.ms%1000,123)
        self.assertEqual(tx,parse(fraude_injectee=True,type_fraude="rafale"))
        for k,v in (("ville",""),("carte_id","autre"),("montant",0),("montant",True),
                    ("devise","USD"),("longitude",181),("latitude",-91),("ts","bad"),
                    ("tx_id",""),("commercant_id",None)):
            with self.subTest(field=k):
                self.assertIsNone(parse(**{k:v}))

    def test_wal_recovery(self):
        self.db.close()
        self.db=database(self.path,compact=True)
        self.run_batch(0,[payment(i) for i in range(5)])
        self.db.close()
        self.db=database(self.path,compact=True)
        self.run_batch(1,[payment(5)])
        self.assertEqual(self.alerts[0]["nb_transactions_60s"],6)

    def test_offsets_with_rollback_and_restart(self):
        self.db.execute("CREATE TABLE offsets(part INTEGER PRIMARY KEY,next INTEGER)")
        process(self.db,0,[payment(i) for i in range(5)],self.alerts.extend,offsets={3:5})
        def unavailable(alerts):
            raise IOError("Kafka indisponible")
        with self.assertRaises(IOError):
            process(self.db,1,[payment(5)],unavailable,offsets={3:6})
        self.db.close()
        self.db=database(self.path)
        self.assertEqual(dict(self.db.execute("SELECT * FROM offsets")),{3:5})
        process(self.db,1,[payment(5)],self.alerts.extend,offsets={3:6})
        self.assertEqual(dict(self.db.execute("SELECT * FROM offsets")),{3:6})
        self.assertEqual(self.alerts[0]["nb_transactions_60s"],6)
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path=Path(temp.name)/"test.sqlite"
        self.db=database(self.path)
        self.addCleanup(lambda:self.db.close())
        self.alerts=[]

    def run_batch(self,n,rows):
        process(self.db,n,rows,self.alerts.extend)

    def test_recovery(self):
        self.run_batch(0,[payment(i) for i in range(5)])
        self.assertEqual(self.alerts,[])
        self.db.close()
        self.db=database(self.path)
        self.run_batch(1,[payment(5)])
        self.run_batch(1,[payment(5)])
        self.run_batch(2,[payment(5)])
        self.assertEqual(len(self.alerts),1)
        self.assertEqual(self.alerts[0]["nb_transactions_60s"],6)

    def test_rollback(self):
        def fail(messages):
            raise IOError("Kafka indisponible")
        with self.assertRaises(IOError):
            process(self.db,0,[payment(1,4000)],fail)
        self.assertEqual(self.db.execute("select batch from progress").fetchone(),(-1,))
        self.run_batch(0,[payment(1,4000)])
        self.assertEqual(self.alerts[0]["regle"],"montant_anormal")

    def test_boundaries(self):
        self.run_batch(0,[payment(0,3500),payment(1,3501),payment(1,3501)])
        self.assertEqual([a["tx_id"] for a in self.alerts],["1"])

    def test_watermark(self):
        self.run_batch(0,[payment(100)])
        self.run_batch(1,[payment(0,4000)])
        self.assertFalse(self.alerts)

    def test_gap(self):
        with self.assertRaises(ValueError):
            self.run_batch(1,[payment(0)])

    def test_long_scenario_reopen_and_counts(self):
        self.db.close()
        self.db=database(self.path,compact=True)
        self.db.execute("CREATE TABLE offsets(part INTEGER PRIMARY KEY,next INTEGER)")
        means={f"C{i:04d}":Decimal(350) for i in range(1,501)}
        cold=payment(-1,4000,"C0500")
        process(self.db,0,[cold],self.alerts.extend,means,{0:1})
        wanted={"-1:montant_anormal"}
        for batch in range(1,101):
            rows=[]
            for pos in range(15*(batch-1),15*batch):
                block,i=divmod(pos,300)
                card=f"C{block+1:04d}" if i%12==0 else f"C{i+101:04d}"
                tx=payment(pos,4000 if i%12==1 else 250,card)
                tx.ms=1800000000000+pos*40
                if i%12==1: wanted.add(f"{pos}:montant_anormal")
                if i%12==0 and i>=60: wanted.add(f"{pos}:rafale")
                rows.append(tx)
            process(self.db,batch,rows,self.alerts.extend,means,{0:1+batch*15})
            if batch==43:
                self.db.close()
                self.db=database(self.path,compact=True)
                process(self.db,batch,rows,self.alerts.extend,means,{0:1+batch*15})
        self.assertEqual(len(self.alerts),226)
        self.assertEqual({a["alerte_id"] for a in self.alerts},wanted)
        self.assertEqual(dict(self.db.execute("SELECT * FROM offsets")),{0:1501})

    def test_lookup(self):
        rows=[payment(0,250),payment(1,251),payment(2,4000,"C0200")]
        for row in rows:
            del row.moyenne
        process(self.db,0,rows,self.alerts.extend,{"C0100":Decimal(25)})
        self.assertEqual([a["tx_id"] for a in self.alerts],["1"])
        self.assertEqual(self.alerts[0]["moyenne_historique"],25)

    def test_invalid_state(self):
        with self.assertRaises(ValueError):
            deserialize_state('{"version":1,"transactions":[],"emitted_burst_ids":["missing"]}')

if __name__=="__main__": unittest.main()
