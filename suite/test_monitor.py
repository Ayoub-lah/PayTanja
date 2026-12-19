import json
from unittest import TestCase
from unittest.mock import Mock,patch
from suite.monitor import parse_alert
from suite.live_server import current


class MonitorTests(TestCase):
    def test_boundary(self):
        msg=Mock()
        msg.value.return_value=json.dumps(dict(tx_id='T1',carte_id='C1',regle='rafale',montant='250.00'))
        msg.partition.return_value=2
        msg.timestamp.return_value=(1,1000)
        for offset,expected in [(9,True),(10,False),(11,False)]:
            msg.offset.return_value=offset
            item=parse_alert(msg,{2:10})
            self.assertEqual(item['history'],expected)
            self.assertEqual(item['montant'],250)
        msg.value.return_value='{}'
        with self.assertRaises(ValueError):
            parse_alert(msg,{2:10})

    def test_disconnect(self):
        with patch('suite.live_server.snapshot',(100,{'feeds':{}})):
            with patch('time.monotonic',return_value=102):
                self.assertTrue(current()['online'])
            with patch('time.monotonic',return_value=110):
                self.assertFalse(current()['online'])
                self.assertIsNone(current()['data'])
