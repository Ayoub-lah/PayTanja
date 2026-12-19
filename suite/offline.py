"""Contrôle indépendant, sans réseau, du scénario et des métriques."""
from decimal import Decimal
from pathlib import Path
import sys
import json
from collections import defaultdict
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"spark"/"jobs"))
from fraud_rules import CardFraudState,FraudTransaction,detect_abnormal_amount,process_burst_transactions

def evaluate(labels, predictions, rule):
    tp=fp=fn=tn=0
    for tx,label in labels.items():
        truth=label==rule
        flag=(tx,rule) in predictions
        tp+=truth and flag
        fp+=not truth and flag
        fn+=truth and not flag
        tn+=not truth and not flag
    return dict(tp=tp,fp=fp,fn=fn,tn=tn,precision=tp/(tp+fp) if tp+fp else None,
                rappel=tp/(tp+fn) if tp+fn else None)

def check():
    states=defaultdict(CardFraudState)
    labels={}
    predicted=set()
    def submit(i,card,value,label):
        tx=FraudTransaction(str(i),card,1800000000000+i*40,Decimal(value),"Tanger")
        labels[tx.tx_id]=label
        alerts=process_burst_transactions(card,states[card],[tx]).alerts
        amount=detect_abnormal_amount(tx,Decimal(350))
        if amount: alerts.append(amount)
        for alert in alerts:
            predicted.add((alert.transaction.tx_id,alert.regle))
    submit(-1,"C0500",4000,"montant_anormal")
    for i in range(300):
        card="C0001" if i%12==0 else f"C{i+2:04d}"
        label="montant_anormal" if i%12==1 else "rafale" if i%12==0 and i>=60 else None
        submit(i,card,4000 if i%12==1 else 250,label)
    assert len(predicted)==46 and len(labels)==301
    result={r:evaluate(labels,predicted,r) for r in ("rafale","montant_anormal")}
    assert result["rafale"]["tp"]==20 and result["montant_anormal"]["tp"]==26
    assert all(v["fp"]==v["fn"]==0 for v in result.values())
    test=evaluate({"a":"rafale","b":None,"c":"rafale","d":None},{("a","rafale"),("b","rafale")},"rafale")
    assert test==dict(tp=1,fp=1,fn=1,tn=1,precision=.5,rappel=.5)
    assert evaluate({},set(),"rafale")["rappel"] is None
    print(json.dumps(result,indent=2))
if __name__=="__main__": check()
