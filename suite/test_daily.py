from pathlib import Path
from tempfile import TemporaryDirectory
import sqlite3
import unittest
from suite.daily_input import decide
from suite.daily_status import check


class DailyTest(unittest.TestCase):
    def test_empty(self):
        empty=[(0,0)]*6
        self.assertEqual(decide({"transactions":empty,"alertes":empty})["transactions"],0)
        with self.assertRaises(ValueError):
            decide({"transactions":empty,"alertes":[(0,1)]*6})

    def test_partitions(self):
        for parts in ([(1,0)]*6,[(0,0)]*5,[(-1,1)]*6):
            with self.assertRaises(ValueError):
                decide({"transactions":parts,"alertes":[(0,0)]*6})
        self.assertEqual(decide({"transactions":[(4,6)]*6,"alertes":[(2,2)]*6})["transactions"],12)

    def test_main_schedule(self):
        with TemporaryDirectory() as tmp:
            home=Path(tmp)
            day="2026-12-18"
            self.assertEqual(check(home,day,False),3)
            db=sqlite3.connect(home/"airflow.db")
            try:
                db.executescript("""
                CREATE TABLE dag_run (run_id,state,dag_id,run_type,data_interval_end);
                CREATE TABLE task_instance (run_id,state,dag_id,task_id);
                INSERT INTO dag_run VALUES ('run','success','paytanja_daily','manual','2026-12-18 00:00:00');
                INSERT INTO task_instance VALUES ('run','skipped','paytanja_daily','daily');
                """)
                self.assertEqual(check(home,day,False),3)
                db.execute("UPDATE dag_run SET run_type='scheduled'")
                db.commit()
                self.assertEqual(check(home,day,False),0)
                self.assertEqual(check(home,"2026-12-19",False),3)
                for state,expected in (("running",3),("failed",2),("success",0)):
                    db.execute("UPDATE dag_run SET state=?",(state,))
                    db.execute("UPDATE task_instance SET state=?",(state,))
                    db.commit()
                    self.assertEqual(check(home,day,False),expected)
            finally:
                db.close()
