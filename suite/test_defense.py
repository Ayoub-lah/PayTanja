import unittest
from datetime import datetime, timezone
from suite.defense import check_alerts, isolated, scenario
from suite.live_server import dashboard


class DefenseTest(unittest.TestCase):
    def setUp(self):
        self.txs = scenario(datetime.now(timezone.utc))
        self.alerts = [dict(tx_id=t["tx_id"], regle=t["type_fraude"], score=1,
                            alerte_id=t["tx_id"]+":"+t["type_fraude"],
                            nb_transactions_60s=6 if t["type_fraude"]=="rafale" else None)
                       for t in self.txs if t["fraude_injectee"]]

    def test_injection(self):
        self.assertEqual(len(set(t["tx_id"] for t in self.txs)), 7)
        self.assertEqual(sum(t["montant"] for t in self.txs), 5500)
        self.assertEqual([t["carte_id"] for t in self.txs], ["C0400"]+["C0401"]*6)
        check_alerts(self.txs[:6], self.alerts[:1])
        check_alerts(self.txs, self.alerts[::-1])

    def test_perte_ou_doublon(self):
        for bad in (self.alerts[:1], self.alerts*2, self.alerts[:1]*2):
            with self.assertRaises(ValueError):
                check_alerts(self.txs, bad)

    def test_etat_perdu(self):
        self.alerts[-1]["nb_transactions_60s"] = 1
        with self.assertRaises(ValueError):
            check_alerts(self.txs, self.alerts)

    def test_isolation(self):
        for run in ("ptmain", "ptjury", "ptjury0123456789ab;id", "../ptjury0123456789ab"):
            with self.assertRaises(ValueError):
                isolated(run)

    def test_journal(self):
        name = "ptjury0123456789ab"
        html = dashboard(name).decode()
        self.assertIn(f'value="{name}-alert"', html)
        self.assertIn(f"selected='{name}-alert'", html)
        self.assertIn('value="alertes"', html)
        self.assertNotIn(name, dashboard().decode())
