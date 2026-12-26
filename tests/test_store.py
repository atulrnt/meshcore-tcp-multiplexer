import os
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from unittest.mock import patch

from store import MessageStore, STORABLE_TYPES

DAY = 86400


class TestStorableTypes(unittest.TestCase):
    def test_contains_expected_types(self):
        for t in (7, 8, 16, 17):
            self.assertIn(t, STORABLE_TYPES)

    def test_excludes_non_message_types(self):
        for t in (0, 1, 2, 5, 10, 15, 18, 100):
            self.assertNotIn(t, STORABLE_TYPES)


class TestMessageStore(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.db_path = os.path.join(self._dir.name, "messages.db")
        self.store = MessageStore(self.db_path)

    def _query(self, sql: str, *args) -> list:
        with closing(sqlite3.connect(self.db_path)) as con:
            rows = con.execute(sql, args).fetchall()
            con.commit()
            return rows

    async def _drain(self, client: str, store: MessageStore | None = None) -> list:
        store = store or self.store
        frames = []
        while (message := await store.next_undelivered(client)) is not None:
            frames.append(message[1])
            await store.mark_delivered(client, [message[0]])
        return frames

    async def test_empty_store_returns_none(self):
        self.assertIsNone(await self.store.next_undelivered("1.2.3.4"))

    async def test_new_client_gets_all_messages_in_order(self):
        expected = [f"msg{i}".encode() for i in range(5)]
        for data in expected:
            await self.store.store(7, data)
        self.assertEqual(await self._drain("1.2.3.4"), expected)

    async def test_message_offered_until_marked_delivered(self):
        packet_id = await self.store.store(7, b"msg")
        for _ in range(2):
            self.assertEqual(
                await self.store.next_undelivered("1.2.3.4"), (packet_id, b"msg")
            )
        await self.store.mark_delivered("1.2.3.4", [packet_id])
        self.assertIsNone(await self.store.next_undelivered("1.2.3.4"))

    async def test_clients_are_independent(self):
        first = await self.store.store(7, b"first")
        await self.store.store(7, b"second")
        await self.store.mark_delivered("client_a", [first])
        self.assertEqual(await self._drain("client_a"), [b"second"])
        self.assertEqual(await self._drain("client_b"), [b"first", b"second"])

    async def test_newer_delivery_does_not_hide_older_message(self):
        await self.store.store(7, b"older")
        newer = await self.store.store(7, b"newer")
        await self.store.mark_delivered("1.2.3.4", [newer])
        self.assertEqual(await self._drain("1.2.3.4"), [b"older"])

    async def test_mark_delivered_ignores_repeats_and_unknown_ids(self):
        packet_id = await self.store.store(7, b"msg")
        await self.store.mark_delivered("1.2.3.4", [packet_id, packet_id, 999])
        await self.store.mark_delivered("1.2.3.4", [packet_id])
        self.assertEqual(
            self._query("SELECT * FROM deliveries"), [("1.2.3.4", packet_id)]
        )

    async def test_state_survives_reopen(self):
        first = await self.store.store(7, b"first")
        await self.store.store(7, b"second")
        await self.store.mark_delivered("1.2.3.4", [first])
        self.assertEqual(
            await self._drain("1.2.3.4", MessageStore(self.db_path)), [b"second"]
        )

    async def _store_aged(self, data: bytes, days: float) -> int:
        packet_id = await self.store.store(7, data)
        self._query(
            "UPDATE packets SET timestamp = ? WHERE id = ?",
            time.time() - days * DAY,
            packet_id,
        )
        return packet_id

    async def test_expired_messages_not_replayed_before_purge(self):
        await self._store_aged(b"old", 31)
        await self.store.store(7, b"recent")
        self.assertEqual(await self._drain("1.2.3.4"), [b"recent"])

    async def test_startup_purges_expired_packets_and_deliveries(self):
        old = await self._store_aged(b"old", 8)
        kept = await self._store_aged(b"kept", 6)
        await self.store.mark_delivered("1.2.3.4", [old, kept])
        MessageStore(self.db_path, retention_days=7)
        self.assertEqual(self._query("SELECT id FROM packets"), [(kept,)])
        self.assertEqual(self._query("SELECT packet_id FROM deliveries"), [(kept,)])

    async def test_periodic_purge_when_storing(self):
        await self._store_aged(b"old", 31)
        await self.store.store(7, b"too soon")
        self.assertEqual(self._query("SELECT count(*) FROM packets"), [(2,)])
        with patch("store._PURGE_INTERVAL", 0):
            await self.store.store(7, b"new")
        self.assertEqual(
            self._query("SELECT data FROM packets ORDER BY id"),
            [(b"too soon",), (b"new",)],
        )

    async def test_zero_retention_keeps_everything(self):
        await self._store_aged(b"ancient", 5000)
        store = MessageStore(self.db_path, retention_days=0)
        with patch("store._PURGE_INTERVAL", 0):
            await store.store(7, b"new")
        self.assertEqual(await self._drain("1.2.3.4", store), [b"ancient", b"new"])


class TestMigration(unittest.IsolatedAsyncioTestCase):
    async def test_watermarks_become_deliveries(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "messages.db")
            now = time.time()
            with closing(sqlite3.connect(path)) as con:
                con.executescript(
                    "CREATE TABLE packets (id INTEGER PRIMARY KEY, "
                    "timestamp REAL NOT NULL, type INTEGER NOT NULL, "
                    "data BLOB NOT NULL);"
                    "CREATE TABLE clients (ip TEXT PRIMARY KEY, "
                    "last_timestamp REAL NOT NULL DEFAULT 0);"
                )
                con.executemany(
                    "INSERT INTO packets (timestamp, type, data) VALUES (?, 7, ?)",
                    [(now - 20, b"seen"), (now - 10, b"missed")],
                )
                con.executemany(
                    "INSERT INTO clients VALUES (?, ?)", [("a", now - 15), ("b", 0)]
                )
                con.commit()

            for _ in range(2):  # the second open must be a no-op
                store = MessageStore(path)
                message = await store.next_undelivered("a")
                self.assertEqual(message[1], b"missed")
                message = await store.next_undelivered("b")
                self.assertEqual(message[1], b"seen")
