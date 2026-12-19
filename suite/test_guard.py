from unittest import TestCase
from unittest.mock import patch
from suite.guard import Guard, sample


class GuardTests(TestCase):
    def test_accounting(self):
        with patch("suite.guard.Path.read_text",return_value="cpu  10 1 2 30 5 3 4 6 10 1\nprocs_running 2\n"):
            self.assertEqual(sample(),(61,9,2))

    def test_pressure(self):
        for system,queue in [(65,1),(5,21)]:
            with patch("suite.guard.sample",side_effect=[(i*100,i*system,queue) for i in range(4)]), \
                 patch("suite.guard.time.monotonic",side_effect=range(0,20,2)):
                guard=Guard()
                guard.check()
                guard.check()
                with self.assertRaises(RuntimeError):
                    guard.check()

    def test_recovery(self):
        with patch("suite.guard.sample",side_effect=[(0,0,0),(100,80,1),(200,90,1),(300,180,1),(400,270,1)]), \
             patch("suite.guard.time.monotonic",side_effect=range(0,24,2)):
            guard=Guard()
            for _ in range(4):
                guard.check()
            self.assertEqual(guard.hot,2)
