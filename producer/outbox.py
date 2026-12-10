
import json
import sqlite3

from pathlib import Path

from producer.settings import OUTBOX_DB_PATH


class TransactionOutbox:

    def __init__(self, db_path=OUTBOX_DB_PATH):

        Path(db_path).parent.mkdir(
            parents=True,
            exist_ok=True
        )

        self.conn = sqlite3.connect(db_path)

        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")

        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tx_id TEXT NOT NULL UNIQUE,
                carte_id TEXT NOT NULL,
                payload TEXT NOT NULL
            )
        """)

        self.conn.commit()

    def add(self, transaction):

        payload = json.dumps(
            transaction,
            ensure_ascii=False
        )

        with self.conn:

            self.conn.execute("""
                INSERT INTO outbox (
                    tx_id,
                    carte_id,
                    payload
                )
                VALUES (?, ?, ?)
                ON CONFLICT(tx_id) DO NOTHING
            """, (
                transaction["tx_id"],
                transaction["carte_id"],
                payload
            ))

    def pending(self, limit=250):

        rows = self.conn.execute("""
            SELECT payload
            FROM outbox
            ORDER BY id ASC
            LIMIT ?
        """, (limit,)).fetchall()

        return [
            json.loads(row[0])
            for row in rows
        ]

    def acknowledge(self, tx_id):

        with self.conn:

            self.conn.execute("""
                DELETE FROM outbox
                WHERE tx_id = ?
            """, (tx_id,))

    def count(self):

        result = self.conn.execute("""
            SELECT COUNT(*)
            FROM outbox
        """).fetchone()

        return result[0]

    def close(self):

        self.conn.close()
