"""Mesure sur un intervalle, sans utiliser les moyennes depuis le démarrage."""
from pathlib import Path
import os
import time


def counters(name):
    data={}
    for line in Path("/proc",name).read_text().splitlines():
        key,_,tail=line.partition(":")
        if not tail:
            continue
        data[key.strip()]=sum(int(n) for n in tail.split()[:os.cpu_count()] if n.isdigit())
    return data


def tasks():
    data={}
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            name,fields=path.read_text().rsplit(")",1)
            rest=fields.split()
            data[(name,rest[19])]=int(rest[11])+int(rest[12])
        except (OSError,IndexError):
            continue
    return data


if __name__=="__main__":
    start=time.monotonic()
    before=[counters("interrupts"),counters("softirqs"),tasks()]
    time.sleep(8)
    after=[counters("interrupts"),counters("softirqs"),tasks()]
    elapsed=time.monotonic()-start
    for label,old,new in zip(("IRQ/s","SOFTIRQ/s","CPU%"),before,after):
        scale=100/os.sysconf("SC_CLK_TCK") if label=="CPU%" else 1
        diff=sorted(((v-old[k],k) for k,v in new.items() if k in old and v>old[k]),reverse=True)
        for value,key in diff[:8]:
            print(label,key[0]+")" if isinstance(key,tuple) else key,round(scale*value/elapsed,2))
