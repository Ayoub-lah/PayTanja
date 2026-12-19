"""Une lecture Kafka et un seul état par carte pour les deux règles."""
import time
from decimal import Decimal
from pyspark.sql.streaming.state import GroupStateTimeout
from fraud_rules import CardFraudState, process_burst_transactions, detect_abnormal_amount
from fraud_config import WATERMARK_DELAY_SECONDS, BURST_WINDOW_MS
from fraud_state import (deserialize_state, serialize_state, dataframe_to_transactions,
                         detections_to_dataframe, FRAUD_STATE_SCHEMA, ALERT_SCHEMA)


def update(key, frames, group):
    card=str(key[0])
    state=deserialize_state(group.get[0]) if group.exists else CardFraudState()
    watermark=group.getCurrentWatermarkMs()
    known=set(state.transactions)
    incoming={}
    means={}
    if not group.hasTimedOut:
        for frame in frames:
            for tx,mean in zip(dataframe_to_transactions([frame]),frame["moyenne"]):
                if tx.tx_id not in known and tx.tx_id not in incoming:
                    incoming[tx.tx_id]=tx
                    means[tx.tx_id]=Decimal(str(mean)) if mean is not None else None
    result=process_burst_transactions(card,state,incoming.values(),watermark if watermark>0 else None)
    for ident,tx in incoming.items():
        if ident in state.transactions:
            amount=detect_abnormal_amount(tx,means[ident])
            if amount: result.alerts.append(amount)
    if state.transactions:
        group.update((serialize_state(state),))
        last=max(tx.event_time_ms for tx in state.transactions.values())
        group.setTimeoutTimestamp(max(last+BURST_WINDOW_MS,watermark+1))
    elif group.exists:
        group.remove()
    if result.alerts:
        yield detections_to_dataframe(result.alerts,time.time_ns()//1_000_000)


def combined(tx):
    return (tx.select("tx_id","carte_id","montant","ville","ts","moyenne")
            .withWatermark("ts",f"{WATERMARK_DELAY_SECONDS} seconds")
            .groupBy("carte_id").applyInPandasWithState(
                func=update,outputStructType=ALERT_SCHEMA,stateStructType=FRAUD_STATE_SCHEMA,
                outputMode="Append",timeoutConf=GroupStateTimeout.EventTimeTimeout))
