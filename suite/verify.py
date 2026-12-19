import json, os
from pathlib import Path
from suite.dashboard import render

def verify(folder):
    rows=(folder/"daily.txt").read_text(encoding="utf8")
    if rows!=(folder/"replay.txt").read_text(encoding="utf8"):
        raise ValueError("Rejeu divergent")
    if "BRONZE 301 46" not in rows or "QUALITE 301 301 0" not in rows:
        raise ValueError("Volumetrie inattendue")
    results={}
    count=0
    total=0
    for line in rows.splitlines():
        if line.startswith("GOLD "):
            _,name,data=line.split(" ",2)
            row=json.loads(data)
            if name=="kpi_journalier":
                count+=row["transactions"]
                total+=row["total_mad"]
            elif name=="evaluation":
                vals=results.setdefault(row["regle"],[0]*4)
                for i,key in enumerate(("tp","fp","fn","tn")):
                    vals[i]+=row[key]
    if count!=301 or total!=26*4000+275*250:
        raise ValueError((count,total))
    if results!={"rafale":[20,0,0,281],"montant_anormal":[26,0,0,275]}:
        raise ValueError(results)
    render(folder)
    print("GOLD_OK",count,total,results)

if __name__=="__main__":
    verify(Path("data/suite")/os.environ.get("PT_RUN","ptdemo01"))
