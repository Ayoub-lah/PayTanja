import unittest, tempfile, json
from pathlib import Path
from suite.verify import verify
from suite.dashboard import render
from suite.extract import measured_runs

class TestAudit(unittest.TestCase):
    def test_direct_evidence(self):
        from suite.extract import direct_evidence,GOLD_SHA256
        rows=["ETAT_OK ptdemo1-tx 1251 1250 1250 1250 1250 1250",
              GOLD_SHA256+"  data/suite/ptdemo1/gold.json","FIN_STABILITE"]
        self.assertEqual(sum(direct_evidence(rows,"ptdemo1")),7501)
        for index,invalid in enumerate(["ETAT_OK ptdemo1-tx 7501","invalide","ECHEC"]):
            altered=rows.copy()
            altered[index]=invalid
            with self.assertRaises(ValueError):
                direct_evidence(altered,"ptdemo1")

    def test_scheduler(self):
        import sqlite3
        from suite.scheduled_check import scheduled,check_output
        with tempfile.TemporaryDirectory() as tmp:
            home=Path(tmp)
            db=sqlite3.connect(home/"airflow.db")
            db.execute("CREATE TABLE dag_run (run_id,state,dag_id,run_type,execution_date)")
            db.execute("INSERT INTO dag_run VALUES ('manual','success','paytanja_daily','manual',2)")
            db.commit()
            self.assertEqual(scheduled(home),(None,"attente"))
            db.execute("INSERT INTO dag_run VALUES ('auto','success','paytanja_daily','scheduled',1)")
            db.commit()
            db.close()
            self.assertEqual(scheduled(home),("auto","success"))
            folder=home/"logs"/"dag_id=paytanja_daily"/"run_id=auto"/"task_id=daily"
            folder.mkdir(parents=True)
            ref=home/"daily.txt"
            lines=["BRONZE 301 46","QUALITE 301 301 0"]+[f"GOLD {i}" for i in range(8)]
            ref.write_text("\n".join(lines))
            log=folder/"attempt=1.log"
            log.write_text("\n".join("test INFO - "+s for s in lines))
            self.assertEqual(check_output(home,"auto",ref),lines)
            log.write_text("test INFO - BRONZE 301 46")
            with self.assertRaises(ValueError):
                check_output(home,"auto",ref)

    def test_grouped_evidence(self):
        lines=["ESSAI ptdemo2 25","DEMARRAGE_MOTEUR_S 38","ALERTE froid f:montant_anormal 1100"]
        for i in range(1125):
            rule="rafale" if i<500 else "montant_anormal"
            lines.append(f"ALERTE charge {i}:{rule} 900")
        lines.extend(["DEBIT 25","OFFSETS_OK ptdemo2-tx 7501","OFFSETS_OK ptdemo2-alert 1126",
                      "SLA_OK 1126 1100","BATCH 0 3000 lecture_ms 150 etat_kafka_ms 55",
                      "BATCH 1 4501 lecture_ms 200 etat_kafka_ms 60","PUBLICATION_JVM_OK","FIN_STABILITE"])
        with tempfile.TemporaryDirectory() as tmp:
            log=Path(tmp)/"audit.log"
            def parse(rows):
                log.write_text("\n".join(rows),encoding="utf8")
                return list(measured_runs(log,"Spark duo groupé"))[0]
            self.assertEqual(len(parse(lines)["segments"]),5)
            for index in (-1,-2,-3):
                with self.assertRaises(ValueError):
                    parse(lines[:index]+lines[len(lines)+index+1:])

    def audit(self,cold=250,rate=25,status="SLA_OK"):
        lines=["ESSAI ptdemo1 1",f"ALERTE froid first:montant_anormal {cold}"]
        for i in range(45):
            rule="rafale" if i<20 else "montant_anormal"
            lines.append(f"ALERTE charge {i}:{rule} 100")
        lines.extend([f"DEBIT {rate}","OFFSETS_OK ptdemo1-tx 301",
                      "OFFSETS_OK ptdemo1-alert 46",f"{status} 46 {cold}",
                      "BATCH 0 1 lecture_ms 110 etat_kafka_ms 16"])
        with tempfile.TemporaryDirectory() as tmp:
            log=Path(tmp)/"audit.log"
            log.write_text("\n".join(lines))
            result,=measured_runs(log,"Spark")
            return result

    def test_cold_boundary(self):
        result=self.audit(cold=5000,status="SLA_NON_ATTEINT")
        self.assertFalse(result["all_ok"])
        self.assertEqual(result["ok"],45)
        self.assertEqual(result["detail"]["montant_anormal"]["late"],1)

    def test_rate(self):
        self.assertFalse(self.audit(rate=24.89,status="SLA_NON_ATTEINT")["all_ok"])
        self.assertTrue(self.audit(rate=24.9)["all_ok"])

    def test_invalid_summary(self):
        with self.assertRaises(ValueError):
            self.audit(cold=6000)

    def test_timing(self):
        result=self.audit()
        self.assertEqual((result["lecture_max_ms"],result["etat_kafka_max_ms"]),(110,16))

class TestSummary(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder=Path(tmp.name)
        rows=['BRONZE 301 46','QUALITE 301 301 0']
        for rule,n in [('rafale',20),('montant_anormal',26)]:
            rows.append('GOLD evaluation '+json.dumps(dict(jour='2026-12-16',regle=rule,tp=n,fp=0,fn=0,tn=301-n)))
        rows.append('GOLD kpi_journalier '+json.dumps(dict(jour='2026-12-16',ville='<Tanger>',transactions=301,total_mad=172750)))
        for name in ('daily','replay'):
            (self.folder/(name+'.txt')).write_text('\n'.join(rows))
        (self.folder/'latences.json').write_text(json.dumps(dict(errors=[],seen={'private':4800},expected={'private':['charge',6]})))

    def test_report(self):
        verify(self.folder)
        page=(self.folder/'dashboard.html').read_text(encoding='utf8')
        self.assertIn('4800 ms',page)
        self.assertIn('&lt;Tanger&gt;',page)
        self.assertNotIn('private',page)

    def test_replay_failure(self):
        (self.folder/'replay.txt').write_text('')
        with self.assertRaises(ValueError):
            verify(self.folder)

    def test_missing(self):
        (self.folder/'latences.json').write_text('{"errors":[],"seen":{},"expected":{"id":["charge",6]}}')
        with self.assertRaises(ValueError):
            render(self.folder)

if __name__=='__main__': unittest.main()
