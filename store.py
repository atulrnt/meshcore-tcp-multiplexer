import asyncio
import sqlite3
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path

# Companion → client packet types worth persisting across reconnections.
# 7  = CONTACT_MSG_RECV    (private message, legacy)
# 8  = CHANNEL_MSG_RECV    (channel message, legacy)
# 16 = CONTACT_MSG_RECV_V3 (private message, v3)
# 17 = CHANNEL_MSG_RECV_V3 (channel message, v3)
STORABLE_TYPES: frozenset[int] = frozenset([7, 8, 16, 17])

DEFAULT_RETENTION_DAYS = 30.0
_PURGE_INTERVAL = 3600  # seconds
_SCHEMA_VERSION = 1


class MessageStore:
    """
    Async wrapper around a SQLite message store.

    All blocking DB calls are dispatched to a thread via asyncio.to_thread
    so they never stall the event loop.

    Schema
    ------
    packets     — one row per stored frame
    deliveries  — which packets each client (keyed by IP) has received

    Packets older than `retention_days` are never replayed and are purged at
    startup and at most hourly as new packets arrive. 0 keeps them forever.
    """

    def __init__(
        self, path: str, retention_days: float = DEFAULT_RETENTION_DAYS
    ) -> None:
        self._path = Path(path)
        self._retention = retention_days * 86400
        self._last_purge = time.monotonic()
        self._setup()

    # ------------------------------------------------------------------
    # Public async API
    # ------------------------------------------------------------------

    async def store(self, packet_type: int, data: bytes) -> int:
        """Persist a frame and return its packet ID."""
        return await asyncio.to_thread(self._store_sync, packet_type, data)

    async def next_undelivered(self, client_ip: str) -> tuple[int, bytes] | None:
        """Return the oldest (ID, frame) this client has not received, if any."""
        return await asyncio.to_thread(self._next_undelivered_sync, client_ip)

    async def mark_delivered(self, client_ip: str, packet_ids: Iterable[int]) -> None:
        await asyncio.to_thread(self._mark_delivered_sync, client_ip, list(packet_ids))

    # ------------------------------------------------------------------
    # Sync helpers (run inside a thread)
    # ------------------------------------------------------------------

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        """Open a connection, run one write transaction, always close."""
        con = sqlite3.connect(self._path, isolation_level=None)
        try:
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("PRAGMA synchronous=NORMAL")
            con.execute("BEGIN IMMEDIATE")
            try:
                yield con
            except BaseException:
                con.execute("ROLLBACK")
                raise
            con.execute("COMMIT")
        finally:
            con.close()

    def _setup(self) -> None:
        with self._transaction() as con:
            con.execute(
                "CREATE TABLE IF NOT EXISTS packets "
                "(id INTEGER PRIMARY KEY, timestamp REAL NOT NULL, "
                " type INTEGER NOT NULL, data BLOB NOT NULL)"
            )
            con.execute(
                "CREATE TABLE IF NOT EXISTS deliveries "
                "(client_ip TEXT NOT NULL, packet_id INTEGER NOT NULL, "
                " PRIMARY KEY (client_ip, packet_id)) WITHOUT ROWID"
            )
            version = con.execute("PRAGMA user_version").fetchone()[0]
            if version < _SCHEMA_VERSION:
                self._migrate_watermarks(con)
                con.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")
            self._purge(con)

    @staticmethod
    def _migrate_watermarks(con: sqlite3.Connection) -> None:
        """Convert the former per-client timestamp watermark to deliveries."""
        if not con.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'clients'"
        ).fetchone():
            return
        con.execute(
            "INSERT OR IGNORE INTO deliveries (client_ip, packet_id) "
            "SELECT c.ip, p.id FROM clients c "
            "JOIN packets p ON p.timestamp <= c.last_timestamp"
        )
        con.execute("DROP TABLE clients")

    def _cutoff(self) -> float:
        return time.time() - self._retention if self._retention else 0.0

    def _purge(self, con: sqlite3.Connection) -> None:
        if not self._retention:
            return
        con.execute("DELETE FROM packets WHERE timestamp < ?", (self._cutoff(),))
        con.execute(
            "DELETE FROM deliveries WHERE packet_id NOT IN (SELECT id FROM packets)"
        )
        self._last_purge = time.monotonic()

    def _store_sync(self, packet_type: int, data: bytes) -> int:
        with self._transaction() as con:
            if time.monotonic() - self._last_purge >= _PURGE_INTERVAL:
                self._purge(con)
            cur = con.execute(
                "INSERT INTO packets (timestamp, type, data) VALUES (?, ?, ?)",
                (time.time(), packet_type, data),
            )
            return cur.lastrowid  # type: ignore[return-value]

    def _next_undelivered_sync(self, client_ip: str) -> tuple[int, bytes] | None:
        with self._transaction() as con:
            return con.execute(
                "SELECT p.id, p.data FROM packets p "
                "WHERE p.timestamp >= ? AND NOT EXISTS "
                "(SELECT 1 FROM deliveries d "
                " WHERE d.client_ip = ? AND d.packet_id = p.id) "
                "ORDER BY p.id LIMIT 1",
                (self._cutoff(), client_ip),
            ).fetchone()

    def _mark_delivered_sync(self, client_ip: str, packet_ids: list[int]) -> None:
        with self._transaction() as con:
            # Select from packets so an already purged ID leaves no orphan row.
            con.executemany(
                "INSERT OR IGNORE INTO deliveries (client_ip, packet_id) "
                "SELECT ?, id FROM packets WHERE id = ?",
                [(client_ip, packet_id) for packet_id in packet_ids],
            )
