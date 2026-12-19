
from bisect import bisect_right

from dataclasses import dataclass, field

from decimal import Decimal

from typing import Dict, Iterable, List, Optional, Set

from fraud_config import (
    RULE_BURST,
    RULE_ABNORMAL_AMOUNT,
    BURST_THRESHOLD,
    BURST_WINDOW_MS,
    AMOUNT_MULTIPLIER,
    DEFAULT_FRAUD_SCORE,
)


# ============================================================
# REPRESENTATION D'UNE TRANSACTION
# ============================================================

@dataclass(frozen=True)
class FraudTransaction:

    tx_id: str

    carte_id: str

    event_time_ms: int

    montant: Decimal

    ville: str


# ============================================================
# REPRESENTATION D'UNE DETECTION
# ============================================================

@dataclass(frozen=True)
class FraudDetection:

    transaction: FraudTransaction

    regle: str

    score: float = DEFAULT_FRAUD_SCORE

    nb_transactions_60s: Optional[int] = None

    moyenne_historique: Optional[Decimal] = None

    @property
    def alerte_id(self) -> str:

        return (
            f"{self.transaction.tx_id}:"
            f"{self.regle}"
        )


# ============================================================
# ETAT D'UNE CARTE BANCAIRE
# ============================================================

@dataclass
class CardFraudState:

    transactions: Dict[
        str,
        FraudTransaction
    ] = field(default_factory=dict)

    emitted_burst_ids: Set[str] = field(
        default_factory=set
    )


# ============================================================
# RESULTAT DU TRAITEMENT D'UN GROUPE
# ============================================================

@dataclass
class BurstProcessingResult:

    alerts: List[FraudDetection] = field(
        default_factory=list
    )

    accepted: int = 0

    duplicates: int = 0

    late: int = 0

    expired: int = 0


# ============================================================
# REGLE 1 - DETECTION DE RAFALE
# ============================================================

def process_burst_transactions(
    carte_id: str,
    state: CardFraudState,
    incoming: Iterable[FraudTransaction],
    watermark_ms: Optional[int] = None,
) -> BurstProcessingResult:

    result = BurstProcessingResult()

    # --------------------------------------------------------
    # 1. Validation et insertion des nouvelles transactions
    # --------------------------------------------------------

    for transaction in incoming:

        if transaction.carte_id != carte_id:

            raise ValueError(
                "Transaction appartenant a une autre carte"
            )

        # Les evenements anterieurs ou egaux au watermark
        # sont exclus de la detection temps reel.

        if (
            watermark_ms is not None
            and transaction.event_time_ms <= watermark_ms
        ):

            result.late += 1

            continue

        # Deduplication dans la periode de retention.

        if transaction.tx_id in state.transactions:

            result.duplicates += 1

            continue

        state.transactions[
            transaction.tx_id
        ] = transaction

        result.accepted += 1

    # --------------------------------------------------------
    # 2. Suppression de l'historique devenu inutile
    # --------------------------------------------------------

    if watermark_ms is not None:

        expiration_ms = (
            watermark_ms - BURST_WINDOW_MS
        )

        expired_ids = [

            tx_id

            for tx_id, transaction
            in state.transactions.items()

            if transaction.event_time_ms <= expiration_ms

        ]

        for tx_id in expired_ids:

            del state.transactions[tx_id]

            state.emitted_burst_ids.discard(tx_id)

        result.expired = len(expired_ids)

    # Aucun nouvel evenement admissible :
    # aucune nouvelle detection necessaire.

    if result.accepted == 0:

        return result

    # --------------------------------------------------------
    # 3. Tri des transactions selon leur Event Time
    # --------------------------------------------------------

    ordered = sorted(

        state.transactions.values(),

        key=lambda transaction: (

            transaction.event_time_ms,

            transaction.tx_id,

        ),

    )

    timestamps = [

        transaction.event_time_ms

        for transaction in ordered

    ]

    # --------------------------------------------------------
    # 4. Calcul des fenetres glissantes
    # --------------------------------------------------------

    for transaction in ordered:

        # Une transaction finalisee par le watermark
        # ne peut plus recevoir de nouvelle alerte.

        if (
            watermark_ms is not None
            and transaction.event_time_ms <= watermark_ms
        ):

            continue

        # Une alerte a deja ete generee pour cette transaction.

        if transaction.tx_id in state.emitted_burst_ids:

            continue

        window_end = transaction.event_time_ms

        window_start = (
            window_end - BURST_WINDOW_MS
        )

        # Fenetre :
        # ]window_start, window_end]
        #
        # bisect_right exclut la borne inferieure
        # et inclut la borne superieure.

        left = bisect_right(
            timestamps,
            window_start
        )

        right = bisect_right(
            timestamps,
            window_end
        )

        count = right - left

        # Seuil strictement superieur a 5.

        if count > BURST_THRESHOLD:

            detection = FraudDetection(

                transaction=transaction,

                regle=RULE_BURST,

                nb_transactions_60s=count,

            )

            result.alerts.append(detection)

            state.emitted_burst_ids.add(
                transaction.tx_id
            )

    return result


# ============================================================
# REGLE 2 - DETECTION DE MONTANT ANORMAL
# ============================================================

def detect_abnormal_amount(
    transaction: FraudTransaction,
    historical_mean: Optional[Decimal],
) -> Optional[FraudDetection]:

    # Aucune moyenne historique disponible :
    # la regle ne peut pas etre appliquee.

    if historical_mean is None:

        return None

    # Une moyenne nulle ou invalide ne doit pas
    # provoquer automatiquement une alerte.

    if not historical_mean.is_finite():

        return None

    if historical_mean <= Decimal("0"):

        return None

    threshold = (

        historical_mean

        * Decimal(AMOUNT_MULTIPLIER)

    )

    if transaction.montant > threshold:

        return FraudDetection(

            transaction=transaction,

            regle=RULE_ABNORMAL_AMOUNT,

            moyenne_historique=historical_mean,

        )

    return None
