
import json
import time

from decimal import Decimal

import pandas as pd

from pyspark.sql.streaming.state import (
    GroupStateTimeout,
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
)

from alert_schema import ALERT_SCHEMA

from fraud_config import (
    BURST_WINDOW_MS,
    WATERMARK_DELAY_SECONDS,
)

from fraud_rules import (
    FraudTransaction,
    FraudDetection,
    CardFraudState,
    process_burst_transactions,
)


# ============================================================
# CONFIGURATION DE L'ETAT
# ============================================================

STATE_VERSION = 1

FRAUD_STATE_SCHEMA = StructType([

    StructField(
        "payload",
        StringType(),
        False
    ),

])

ALERT_COLUMNS = ALERT_SCHEMA.fieldNames()


# ============================================================
# SERIALISATION DE L'ETAT
# ============================================================

def serialize_state(state: CardFraudState) -> str:

    payload = {

        "version": STATE_VERSION,

        "transactions": [

            {
                "tx_id": transaction.tx_id,

                "carte_id": transaction.carte_id,

                "event_time_ms": (
                    transaction.event_time_ms
                ),

                "montant": str(
                    transaction.montant
                ),

                "ville": transaction.ville,
            }

            for transaction
            in state.transactions.values()

        ],

        "emitted_burst_ids": sorted(
            state.emitted_burst_ids
        ),

    }

    return json.dumps(

        payload,

        ensure_ascii=False,

        separators=(",", ":"),

        sort_keys=True,

    )


# ============================================================
# DESERIALISATION DE L'ETAT
# ============================================================

def deserialize_state(payload: str) -> CardFraudState:

    data = json.loads(payload)

    if data.get("version") != STATE_VERSION:

        raise ValueError(
            "Version de l'etat incompatible"
        )

    state = CardFraudState()

    for record in data["transactions"]:

        transaction = FraudTransaction(

            tx_id=record["tx_id"],

            carte_id=record["carte_id"],

            event_time_ms=int(
                record["event_time_ms"]
            ),

            montant=Decimal(
                record["montant"]
            ),

            ville=record["ville"],

        )

        if transaction.tx_id in state.transactions:

            raise ValueError(
                "Doublon dans l'etat restaure"
            )

        state.transactions[
            transaction.tx_id
        ] = transaction

    state.emitted_burst_ids = set(
        data["emitted_burst_ids"]
    )

    if not state.emitted_burst_ids.issubset(
        state.transactions.keys()
    ):

        raise ValueError(
            "Identifiants d'alertes incoherents"
        )

    return state


# ============================================================
# CONVERSION DES TIMESTAMPS
# ============================================================

def timestamp_to_ms(value) -> int:

    timestamp = pd.Timestamp(value)

    if pd.isna(timestamp):

        raise ValueError(
            "Timestamp invalide"
        )

    return int(
        timestamp.value // 1_000_000
    )


def ms_to_timestamp(value: int):

    # Timestamp UTC sans timezone explicite,
    # compatible avec la session Spark UTC.

    return pd.Timestamp(
        value,
        unit="ms",
        tz="UTC"
    ).tz_localize(None)


# ============================================================
# CONVERSION DES TRANSACTIONS SPARK
# ============================================================

def dataframe_to_transactions(pdf_iterator):

    for pdf in pdf_iterator:

        if pdf.empty:

            continue

        for row in pdf.itertuples(index=False):

            yield FraudTransaction(

                tx_id=str(row.tx_id),

                carte_id=str(row.carte_id),

                event_time_ms=timestamp_to_ms(
                    row.ts
                ),

                montant=Decimal(
                    str(row.montant)
                ),

                ville=str(row.ville),

            )


# ============================================================
# CONVERSION DES ALERTES
# ============================================================

def detection_to_record(
    detection: FraudDetection,
    detected_at_ms: int,
) -> dict:

    transaction = detection.transaction

    return {

        "alerte_id": detection.alerte_id,

        "tx_id": transaction.tx_id,

        "carte_id": transaction.carte_id,

        "regle": detection.regle,

        "score": float(detection.score),

        "montant": transaction.montant,

        "ville": transaction.ville,

        "ts": ms_to_timestamp(
            transaction.event_time_ms
        ),

        "detected_at": ms_to_timestamp(
            detected_at_ms
        ),

        "nb_transactions_60s": (
            detection.nb_transactions_60s
        ),

        "moyenne_historique": (
            detection.moyenne_historique
        ),

        "latence_ms": (

            detected_at_ms

            - transaction.event_time_ms

        ),

    }


def detections_to_dataframe(
    detections,
    detected_at_ms: int,
) -> pd.DataFrame:

    records = [

        detection_to_record(
            detection,
            detected_at_ms
        )

        for detection in detections

    ]

    pdf = pd.DataFrame(

        records,

        columns=ALERT_COLUMNS,

    )

    # Entier nullable compatible avec Arrow.

    pdf["nb_transactions_60s"] = pd.array(

        pdf["nb_transactions_60s"],

        dtype="Int64",

    )

    pdf["latence_ms"] = pdf[
        "latence_ms"
    ].astype("int64")

    pdf["score"] = pdf[
        "score"
    ].astype("float64")

    return pdf


# ============================================================
# TRAITEMENT STATEFUL PAR CARTE
# ============================================================

def update_fraud_state(
    key,
    pdf_iterator,
    group_state,
):

    carte_id = str(key[0])

    # --------------------------------------------------------
    # 1. Recuperation du watermark
    # --------------------------------------------------------

    current_watermark = int(

        group_state.getCurrentWatermarkMs()

    )

    watermark_ms = (

        current_watermark

        if current_watermark > 0

        else None

    )

    # --------------------------------------------------------
    # 2. Restauration de l'etat
    # --------------------------------------------------------

    if group_state.exists:

        state = deserialize_state(

            group_state.get[0]

        )

    else:

        state = CardFraudState()

    # Verification de l'isolation de la carte.

    for transaction in state.transactions.values():

        if transaction.carte_id != carte_id:

            raise ValueError(
                "Etat appartenant a une autre carte"
            )

    # --------------------------------------------------------
    # 3. Gestion du timeout Event Time
    # --------------------------------------------------------

    if group_state.hasTimedOut:

        incoming = []

    else:

        incoming = dataframe_to_transactions(

            pdf_iterator

        )

    # --------------------------------------------------------
    # 4. Application de la regle de rafale
    # --------------------------------------------------------

    result = process_burst_transactions(

        carte_id=carte_id,

        state=state,

        incoming=incoming,

        watermark_ms=watermark_ms,

    )

    # --------------------------------------------------------
    # 5. Suppression ou sauvegarde de l'etat
    # --------------------------------------------------------

    if not state.transactions:

        if group_state.exists:

            group_state.remove()

    else:

        group_state.update((

            serialize_state(state),

        ))

        # L'historique devient entierement inutile
        # lorsque le watermark depasse le dernier
        # evenement de la carte de 60 secondes.

        max_event_time_ms = max(

            transaction.event_time_ms

            for transaction

            in state.transactions.values()

        )

        timeout_ms = max(

            max_event_time_ms + BURST_WINDOW_MS,

            current_watermark + 1,

        )

        group_state.setTimeoutTimestamp(

            int(timeout_ms)

        )

    # --------------------------------------------------------
    # 6. Generation des alertes
    # --------------------------------------------------------

    if result.alerts:

        detected_at_ms = (

            time.time_ns() // 1_000_000

        )

        yield detections_to_dataframe(

            result.alerts,

            detected_at_ms,

        )


# ============================================================
# CONSTRUCTION DU PIPELINE STATEFUL
# ============================================================

def build_fraud_stream(valid_transactions):

    selected = valid_transactions.select(

        "tx_id",

        "carte_id",

        "montant",

        "ville",

        "ts",

    )

    watermarked = selected.withWatermark(

        "ts",

        f"{WATERMARK_DELAY_SECONDS} seconds",

    )

    return (

        watermarked

        .groupBy("carte_id")

        .applyInPandasWithState(

            func=update_fraud_state,

            outputStructType=ALERT_SCHEMA,

            stateStructType=FRAUD_STATE_SCHEMA,

            outputMode="Append",

            timeoutConf=(

                GroupStateTimeout.EventTimeTimeout

            ),

        )

    )
