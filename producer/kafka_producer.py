
import json
import time

from confluent_kafka import Producer, KafkaException

from producer.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_DELIVERY_TIMEOUT_MS,
    KAFKA_RECONNECT_DELAY_SECONDS,
    MAX_IN_FLIGHT_TRANSACTIONS,
)


class KafkaTransactionProducer:

    def __init__(self, outbox):

        self.outbox = outbox
        self.producer = None

        self.in_flight = set()

        self.fatal_error = False
        self.next_reconnect = 0
        self.next_retry = 0

        self.stats = {
            "envoyees": 0,
            "ok": 0,
            "erreur": 0,
            "reconnexions": 0,
        }

        self._create_producer()

    def _create_producer(self):

        self.producer = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "paytanja-producer",
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 20,
            "delivery.timeout.ms": KAFKA_DELIVERY_TIMEOUT_MS,
            "partitioner": "murmur2_random",
            "error_cb": self._error_callback,
        })

        self.fatal_error = False

        print("[KAFKA] Producteur initialise.")

    def _error_callback(self, err):

        if err.fatal():

            self.fatal_error = True

            print("[KAFKA] Erreur fatale :", err)

    def delivery_report(self, tx_id, err, msg):

        self.in_flight.discard(tx_id)

        if err is None:

            self.outbox.acknowledge(tx_id)

            self.stats["ok"] += 1

        else:

            self.stats["erreur"] += 1

            self.next_retry = (
                time.monotonic()
                + KAFKA_RECONNECT_DELAY_SECONDS
            )

            if err.fatal():
                self.fatal_error = True

            print(
                "[KAFKA] Transaction conservee :",
                tx_id,
                err
            )

    def _reset_producer(self):

        print("[KAFKA] Reinitialisation du producteur.")

        # Les transactions restent dans SQLite.
        self.producer = None
        self.in_flight.clear()

        self.next_reconnect = (
            time.monotonic()
            + KAFKA_RECONNECT_DELAY_SECONDS
        )

    def poll(self, timeout=0):

        if self.producer is not None:

            try:
                self.producer.poll(timeout)

            except KafkaException as exc:

                print("[KAFKA] Erreur poll :", exc)

                self.fatal_error = True

        if self.fatal_error and self.producer is not None:

            self._reset_producer()

        if self.producer is None:

            if time.monotonic() >= self.next_reconnect:

                try:

                    self._create_producer()

                    self.stats["reconnexions"] += 1

                except KafkaException as exc:

                    print("[KAFKA] Reconnexion impossible :", exc)

                    self.next_reconnect = (
                        time.monotonic()
                        + KAFKA_RECONNECT_DELAY_SECONDS
                    )

    def send_pending(self):

        self.poll(0)

        if self.producer is None:
            return

        if time.monotonic() < self.next_retry:
            return

        if len(self.in_flight) >= MAX_IN_FLIGHT_TRANSACTIONS:
            return

        transactions = self.outbox.pending(
            MAX_IN_FLIGHT_TRANSACTIONS
        )

        for transaction in transactions:

            if len(self.in_flight) >= MAX_IN_FLIGHT_TRANSACTIONS:
                break

            tx_id = transaction["tx_id"]

            if tx_id in self.in_flight:
                continue

            key = transaction["carte_id"].encode("utf-8")

            value = json.dumps(
                transaction,
                ensure_ascii=False
            ).encode("utf-8")

            try:

                self.producer.produce(
                    topic=KAFKA_TOPIC,
                    key=key,
                    value=value,
                    callback=lambda err, msg, tid=tx_id:
                        self.delivery_report(tid, err, msg)
                )

                self.in_flight.add(tx_id)

                self.stats["envoyees"] += 1

            except BufferError:

                break

            except KafkaException as exc:

                print("[KAFKA] Erreur publication :", exc)

                self.fatal_error = True

                self._reset_producer()

                break

        self.poll(0)

    def send(self, transaction):

        # Persistance AVANT publication Kafka.
        self.outbox.add(transaction)

        self.send_pending()

    def close(self):

        deadline = time.monotonic() + 10

        while (
            self.outbox.count() > 0
            and time.monotonic() < deadline
        ):

            self.send_pending()

            time.sleep(0.05)

        if self.producer is not None:

            try:

                self.producer.flush(2)

            except KafkaException as exc:

                print("[KAFKA] Erreur fermeture :", exc)

        self.producer = None

        remaining = self.outbox.count()

        print(
            "[OUTBOX] Transactions conservees :",
            remaining
        )

        return remaining
