"""Contrôle léger de la charge du noyau Ubuntu pendant le test."""
from pathlib import Path
import time

def sample():
    cpu = Path("/proc/stat").read_text().splitlines()
    ticks = list(map(int, cpu[0].split()[1:9]))
    queue = next(int(x.split()[1]) for x in cpu if x.startswith("procs_running "))
    return sum(ticks), ticks[2]+ticks[5]+ticks[6], queue

class Guard:
    def __init__(self):
        self.previous = sample()
        self.next = time.monotonic()+2
        self.hot = 0

    def check(self):
        if time.monotonic() < self.next:
            return
        total, system, queue = sample()
        elapsed = total-self.previous[0]
        percent = 100*(system-self.previous[1])/max(1,elapsed)
        self.previous = total, system, queue
        self.next = time.monotonic()+2
        self.hot = self.hot+1 if percent>=65 or queue>20 else 0
        if self.hot:
            print("PRESSION_VM",round(percent,1),queue,self.hot,flush=True)
        if self.hot>=3:
            raise RuntimeError("Arrêt préventif du test Spark pour surcharge VM")
