import asyncio
import os
import socket
import sqlite3
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

from framing import CLIENT_START, COMPANION_START, read_frame
from mux import MeshCoreMux
from store import MessageStore


def _get_free_port() -> int:
    with socket.socket() as s:
        s.bind(("", 0))
        return s.getsockname()[1]


def _companion_frame(packet_type: int, body: bytes = b"") -> bytes:
    payload = bytes([packet_type]) + body
    return bytes([COMPANION_START]) + len(payload).to_bytes(2, "little") + payload


def _client_frame(cmd: int, body: bytes = b"") -> bytes:
    payload = bytes([cmd]) + body
    return bytes([CLIENT_START]) + len(payload).to_bytes(2, "little") + payload


SYNC = _client_frame(10)  # SYNC_NEXT_MESSAGE


def _make_mux(**kwargs) -> MeshCoreMux:
    defaults = dict(
        companion_host="127.0.0.1",
        companion_port=5000,
        listen_host="127.0.0.1",
        listen_port=5001,
    )
    defaults.update(kwargs)
    return MeshCoreMux(**defaults)


# ---------------------------------------------------------------------------
# Unit tests — frame builders and pure response handlers
# ---------------------------------------------------------------------------


class TestFrameBuilders(unittest.TestCase):
    def test_build_channel_frame_structure(self):
        mux = _make_mux(beacon_channel=2)
        frame = mux._build_channel_frame("2024-01-01T00:00:00Z")
        self.assertEqual(frame[0], CLIENT_START)
        length = int.from_bytes(frame[1:3], "little")
        self.assertEqual(len(frame), 3 + length)
        self.assertEqual(frame[3], 0x03)  # send-channel-message cmd
        self.assertEqual(frame[5], 2)  # beacon_channel index

    def test_build_channel_frame_text_encoded(self):
        mux = _make_mux(beacon_channel=0)
        text = "hello"
        frame = mux._build_channel_frame(text)
        # payload: [0x03][0x00][ch][ts 4B][text...]
        self.assertIn(text.encode(), frame)

    def test_build_get_channel_frame(self):
        mux = _make_mux(beacon_channel=3)
        frame = mux._build_get_channel_frame()
        self.assertEqual(frame[0], CLIENT_START)
        self.assertEqual(frame[3], 0x1F)  # GET_CHANNEL
        self.assertEqual(frame[4], 3)  # channel index

    def test_build_telemetry_req_frame(self):
        pubkey = bytes(range(32))
        mux = _make_mux(telemetry_pubkey=pubkey)
        frame = mux._build_telemetry_req_frame()
        self.assertEqual(frame[0], CLIENT_START)
        self.assertEqual(frame[3], 0x27)  # CMD_SEND_TELEMETRY_REQ
        self.assertEqual(frame[7:], pubkey)

    def test_build_telemetry_req_frame_length(self):
        pubkey = bytes(32)
        mux = _make_mux(telemetry_pubkey=pubkey)
        frame = mux._build_telemetry_req_frame()
        length = int.from_bytes(frame[1:3], "little")
        # payload = 4 header bytes + 32 pubkey bytes
        self.assertEqual(length, 36)


class TestResponseHandlers(unittest.TestCase):
    def test_log_channel_info_too_short(self):
        mux = _make_mux()
        mux._log_channel_info(bytes(10))  # must not raise

    def test_log_channel_info_valid(self):
        mux = _make_mux()
        name = b"TestChan\x00" + b"\x00" * 24
        psk = b"\xab" * 16
        payload = bytes([0x12, 5]) + name + psk
        frame = bytes([COMPANION_START]) + len(payload).to_bytes(2, "little") + payload
        mux._log_channel_info(frame)  # must not raise

    def test_log_channel_info_empty_name(self):
        mux = _make_mux()
        name = b"\x00" * 32
        psk = b"\x00" * 16
        payload = bytes([0x12, 0]) + name + psk
        frame = bytes([COMPANION_START]) + len(payload).to_bytes(2, "little") + payload
        mux._log_channel_info(frame)  # must not raise

    def test_handle_telemetry_response_too_short(self):
        mux = _make_mux()
        mux._handle_telemetry_response(bytes(5))  # must not raise

    def test_handle_telemetry_response_valid(self):
        mux = _make_mux()
        pubkey = b"\x01\x02\x03\x04\x05\x06"
        # temperature ch0 = 25.0°C
        lpp = bytes([0x00, 0x67, 0x00, 0xFA])
        payload = bytes([0x8B, 0x00]) + pubkey + lpp
        frame = bytes([COMPANION_START]) + len(payload).to_bytes(2, "little") + payload
        mux._handle_telemetry_response(frame)  # must not raise

    def test_write_queue_overflow_drops_oldest(self):
        mux = _make_mux(queue_depth=2)
        mux._write_queue.put_nowait(b"frame1")
        mux._write_queue.put_nowait(b"frame2")
        self.assertTrue(mux._write_queue.full())
        # Simulate the overflow behavior in _handle_client
        if mux._write_queue.full():
            try:
                mux._write_queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        mux._write_queue.put_nowait(b"frame3")
        items = []
        while not mux._write_queue.empty():
            items.append(mux._write_queue.get_nowait())
        self.assertNotIn(b"frame1", items)
        self.assertIn(b"frame2", items)
        self.assertIn(b"frame3", items)


class TestCompanionCleanup(unittest.IsolatedAsyncioTestCase):
    async def test_read_failure_reaps_writer_and_closes_connection(self):
        mux = _make_mux()
        writer = Mock()
        writer_started = asyncio.Event()
        writer_stopped = asyncio.Event()

        async def fail_read(_):
            await writer_started.wait()
            raise OSError("companion gone")

        async def block_write(_):
            writer_started.set()
            try:
                await asyncio.Future()
            finally:
                writer_stopped.set()

        with patch.object(
            mux, "_companion_read_loop", side_effect=fail_read
        ), patch.object(mux, "_companion_write_loop", side_effect=block_write):
            with self.assertRaisesRegex(OSError, "companion gone"):
                await asyncio.wait_for(mux._run_companion(Mock(), writer), timeout=1.0)
        self.assertTrue(writer_stopped.is_set())
        self.assertFalse(mux._companion_ready.is_set())
        writer.close.assert_called_once()

    async def test_cancellation_during_child_cleanup_propagates(self):
        mux = _make_mux()
        writer = Mock()
        writer_started = asyncio.Event()
        cleaning = asyncio.Event()
        child_tasks = []

        async def fail_read(_):
            await writer_started.wait()
            raise OSError("companion gone")

        async def slow_cleanup(_):
            child_tasks.append(asyncio.current_task())
            writer_started.set()
            try:
                await asyncio.Future()
            finally:
                cleaning.set()
                await asyncio.Future()

        with patch.object(
            mux, "_companion_read_loop", side_effect=fail_read
        ), patch.object(mux, "_companion_write_loop", side_effect=slow_cleanup):
            task = asyncio.create_task(mux._run_companion(Mock(), writer))
            await asyncio.wait_for(cleaning.wait(), timeout=1.0)
            task.cancel()
            done, _ = await asyncio.wait([task], timeout=1.0)
            self.assertIn(task, done, "cancellation during cleanup was swallowed")
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertTrue(all(child.done() for child in child_tasks))
        self.assertFalse(mux._companion_ready.is_set())
        writer.close.assert_called_once()


class TestTelemetryPolling(unittest.IsolatedAsyncioTestCase):
    async def test_warns_when_no_target_response_arrives(self):
        mux = _make_mux(telemetry_pubkey=bytes(range(32)), telemetry_refresh=60)
        mux._companion_ready.set()
        with patch("mux.asyncio.sleep", new_callable=AsyncMock) as sleep:
            sleep.side_effect = [None, asyncio.CancelledError()]
            with self.assertLogs("mux", level="WARNING") as logs:
                with self.assertRaises(asyncio.CancelledError):
                    await mux._telemetry_loop()
        self.assertEqual(len(logs.output), 1)
        self.assertIn("no response from 000102030405 within 60s", logs.output[0])
        self.assertEqual(
            mux._write_queue.get_nowait(), mux._build_telemetry_req_frame()
        )

    async def test_target_response_suppresses_missing_response_warning(self):
        mux = _make_mux(telemetry_pubkey=bytes(range(32)), telemetry_refresh=60)
        mux._companion_ready.set()
        calls = 0

        async def respond_then_cancel(_):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise asyncio.CancelledError()
            mux._handle_telemetry_response(
                _companion_frame(0x8B, b"\x00" + bytes(range(6)))
            )

        with patch("mux.asyncio.sleep", side_effect=respond_then_cancel), patch(
            "mux.log.warning"
        ) as warning:
            with self.assertRaises(asyncio.CancelledError):
                await mux._telemetry_loop()
        warning.assert_not_called()


# ---------------------------------------------------------------------------
# Fake companion server
# ---------------------------------------------------------------------------


class FakeCompanion:
    def __init__(self):
        self.received_frames: list[bytes] = []
        self._server = None
        self._writers: list[asyncio.StreamWriter] = []
        self._connected = asyncio.Event()

    async def start(self, host: str = "127.0.0.1") -> int:
        self._server = await asyncio.start_server(self._handle, host, 0)
        return self._server.sockets[0].getsockname()[1]

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._writers.append(writer)
        self._connected.set()
        try:
            while True:
                frame = await read_frame(reader, CLIENT_START)
                self.received_frames.append(frame)
        except Exception:
            pass
        finally:
            writer.close()
            await writer.wait_closed()
            if writer in self._writers:
                self._writers.remove(writer)

    async def send(self, frame: bytes) -> None:
        for w in list(self._writers):
            w.write(frame)
            await w.drain()

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    async def wait_connected(self, timeout: float = 2.0) -> None:
        await asyncio.wait_for(self._connected.wait(), timeout)


# ---------------------------------------------------------------------------
# Integration tests — basic message routing
# ---------------------------------------------------------------------------


class TestMuxIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.companion = FakeCompanion()
        companion_port = await self.companion.start()

        self.listen_port = _get_free_port()
        self.mux = MeshCoreMux(
            companion_host="127.0.0.1",
            companion_port=companion_port,
            listen_host="127.0.0.1",
            listen_port=self.listen_port,
            queue_depth=64,
        )
        self.mux_task = asyncio.create_task(self.mux.run())
        await asyncio.wait_for(self.mux._companion_ready.wait(), timeout=2.0)

    async def asyncTearDown(self):
        self.mux_task.cancel()
        try:
            await asyncio.wait_for(self.mux_task, timeout=1.0)
        except (asyncio.CancelledError, Exception):
            pass
        await self.companion.stop()

    async def _connect_client(self):
        r, w = await asyncio.open_connection("127.0.0.1", self.listen_port)
        # Wait until mux has registered this client
        deadline = asyncio.get_event_loop().time() + 2.0
        while asyncio.get_event_loop().time() < deadline:
            if len(self.mux._clients) > 0:
                break
            await asyncio.sleep(0.005)
        return r, w

    async def test_companion_frame_reaches_client(self):
        reader, writer = await self._connect_client()
        try:
            frame = _companion_frame(8, b"hello client")
            await self.companion.send(frame)
            received = await asyncio.wait_for(
                read_frame(reader, COMPANION_START), timeout=2.0
            )
            self.assertEqual(received, frame)
        finally:
            writer.close()

    async def test_client_frame_reaches_companion(self):
        reader, writer = await self._connect_client()
        try:
            frame = _client_frame(0x01, b"from client")
            writer.write(frame)
            await writer.drain()

            deadline = asyncio.get_event_loop().time() + 2.0
            while asyncio.get_event_loop().time() < deadline:
                if self.companion.received_frames:
                    break
                await asyncio.sleep(0.005)

            self.assertTrue(len(self.companion.received_frames) > 0)
            self.assertEqual(self.companion.received_frames[-1], frame)
        finally:
            writer.close()

    async def test_broadcast_reaches_all_clients(self):
        r1, w1 = await self._connect_client()

        r2, w2 = await asyncio.open_connection("127.0.0.1", self.listen_port)
        deadline = asyncio.get_event_loop().time() + 2.0
        while asyncio.get_event_loop().time() < deadline:
            if len(self.mux._clients) >= 2:
                break
            await asyncio.sleep(0.005)

        try:
            frame = _companion_frame(7, b"broadcast")
            await self.companion.send(frame)

            recv1 = await asyncio.wait_for(read_frame(r1, COMPANION_START), timeout=2.0)
            recv2 = await asyncio.wait_for(read_frame(r2, COMPANION_START), timeout=2.0)
            self.assertEqual(recv1, frame)
            self.assertEqual(recv2, frame)
        finally:
            w1.close()
            w2.close()

    async def test_telemetry_response_processed_and_forwarded_to_all_clients(self):
        r1, w1 = await self._connect_client()
        r2, w2 = await asyncio.open_connection("127.0.0.1", self.listen_port)
        try:
            deadline = asyncio.get_running_loop().time() + 2.0
            while (
                len(self.mux._clients) < 2
                and asyncio.get_running_loop().time() < deadline
            ):
                await asyncio.sleep(0.005)
            self.assertEqual(len(self.mux._clients), 2)
            frame = _companion_frame(
                0x8B, b"\x00\x01\x02\x03\x04\x05\x06\x00\x67\x00\xfa"
            )
            publisher = Mock()
            self.mux._mqtt_publisher = publisher
            await self.companion.send(frame)
            for reader in (r1, r2):
                received = await asyncio.wait_for(
                    read_frame(reader, COMPANION_START), timeout=2.0
                )
                self.assertEqual(received, frame)
            publisher.publish_telemetry.assert_called_once_with(
                "010203040506", {"temperature_c_ch0": 25.0}
            )
        finally:
            w1.close()
            w2.close()

    async def test_telemetry_sink_failures_do_not_disconnect_companion(self):
        reader, writer = await self._connect_client()
        self.mux._telemetry_csv = "unused.csv"
        publisher = Mock()
        self.mux._mqtt_publisher = publisher
        frame = _companion_frame(0x8B, b"\x00" + bytes(range(6)) + b"\x00\x67\x00\xfa")
        regular_frame = _companion_frame(8, b"still connected")
        try:
            for csv_error, mqtt_error in (
                (OSError("CSV unavailable"), None),
                (None, RuntimeError("MQTT unavailable")),
                (OSError("CSV unavailable"), RuntimeError("MQTT unavailable")),
            ):
                with self.subTest(csv_error=csv_error, mqtt_error=mqtt_error):
                    publisher.reset_mock()
                    publisher.publish_telemetry.side_effect = mqtt_error
                    with patch(
                        "mux.telemetry_mod.append_row", side_effect=csv_error
                    ) as append:
                        with self.assertLogs("mux", level="ERROR"):
                            await self.companion.send(frame)
                            await self.companion.send(regular_frame)
                            for expected in (frame, regular_frame):
                                received = await asyncio.wait_for(
                                    read_frame(reader, COMPANION_START), timeout=2.0
                                )
                                self.assertEqual(received, expected)
                        append.assert_called_once()
                        publisher.publish_telemetry.assert_called_once()
                        self.assertTrue(self.mux._companion_ready.is_set())
        finally:
            writer.close()

    async def test_other_node_telemetry_forwarded_but_not_saved(self):
        reader, writer = await self._connect_client()
        self.mux._telemetry_pubkey = bytes(range(32))
        self.mux._telemetry_csv = "unused.csv"
        publisher = Mock()
        self.mux._mqtt_publisher = publisher
        frame = _companion_frame(0x8B, b"\x00" + b"\xaa" * 6 + b"\x00\x67\x00\xfa")
        try:
            with patch("mux.telemetry_mod.append_row") as append:
                await self.companion.send(frame)
                received = await asyncio.wait_for(
                    read_frame(reader, COMPANION_START), timeout=2.0
                )
                self.assertEqual(received, frame)
                append.assert_not_called()
                publisher.publish_telemetry.assert_not_called()
                self.assertFalse(self.mux._telemetry_received.is_set())
        finally:
            writer.close()

    async def test_telemetry_processing_failure_still_forwards_response(self):
        reader, writer = await self._connect_client()
        try:
            frame = _companion_frame(0x8B, b"\x00" + bytes(range(6)))
            with patch.object(
                self.mux,
                "_handle_telemetry_response",
                side_effect=ValueError("bad data"),
            ), self.assertLogs("mux", level="ERROR"):
                await self.companion.send(frame)
                received = await asyncio.wait_for(
                    read_frame(reader, COMPANION_START), timeout=2.0
                )
                self.assertEqual(received, frame)
                self.assertTrue(self.mux._companion_ready.is_set())
        finally:
            writer.close()

    async def test_short_telemetry_response_still_forwarded(self):
        reader, writer = await self._connect_client()
        try:
            frame = _companion_frame(0x8B)
            with self.assertLogs("mux", level="WARNING"):
                await self.companion.send(frame)
                received = await asyncio.wait_for(
                    read_frame(reader, COMPANION_START), timeout=2.0
                )
                self.assertEqual(received, frame)
        finally:
            writer.close()

    async def test_run_cancellation_stops_companion_loops(self):
        reader, writer = await self._connect_client()
        self.addAsyncCleanup(writer.wait_closed)
        self.addCleanup(writer.close)
        self.mux_task.cancel()
        done, _ = await asyncio.wait([self.mux_task], timeout=1.0)
        self.assertIn(self.mux_task, done, "mux shutdown did not finish")
        with self.assertRaises(asyncio.CancelledError):
            await self.mux_task
        self.assertEqual(await asyncio.wait_for(reader.read(), timeout=1.0), b"")
        self.assertFalse(self.mux._clients)
        self.assertFalse(self.mux._companion_ready.is_set())
        self.assertFalse(
            [
                task
                for task in asyncio.all_tasks()
                if task.get_coro().__qualname__
                in (
                    "MeshCoreMux._companion_read_loop",
                    "MeshCoreMux._companion_write_loop",
                )
            ],
            "companion child tasks leaked after shutdown",
        )

    async def test_channel_info_forwarded_to_client_when_beacon_disabled(self):
        reader, writer = await self._connect_client()
        try:
            name = b"TestChan\x00" + b"\x00" * 24
            psk = b"\xab" * 16
            payload = bytes([0x12, 0]) + name + psk
            chan_frame = (
                bytes([COMPANION_START]) + len(payload).to_bytes(2, "little") + payload
            )

            await self.companion.send(chan_frame)

            received = await asyncio.wait_for(
                read_frame(reader, COMPANION_START), timeout=2.0
            )
            self.assertEqual(received, chan_frame)
        finally:
            writer.close()

    async def test_channel_info_not_forwarded_to_client_when_beacon_enabled(self):
        self.mux._beacon = 60.0
        reader, writer = await self._connect_client()
        try:
            name = b"TestChan\x00" + b"\x00" * 24
            psk = b"\xab" * 16
            payload = bytes([0x12, 0]) + name + psk
            chan_frame = (
                bytes([COMPANION_START]) + len(payload).to_bytes(2, "little") + payload
            )
            regular_frame = _companion_frame(8, b"follow-up")

            await self.companion.send(chan_frame)
            await asyncio.sleep(0.05)
            await self.companion.send(regular_frame)

            received = await asyncio.wait_for(
                read_frame(reader, COMPANION_START), timeout=2.0
            )
            self.assertEqual(received, regular_frame)
        finally:
            writer.close()

    async def test_dead_client_removed_on_broadcast(self):
        reader, writer = await self._connect_client()
        writer.close()
        await asyncio.sleep(0.05)

        # Broadcast should not raise even with a dead writer
        frame = _companion_frame(8, b"after disconnect")
        await self.companion.send(frame)
        await asyncio.sleep(0.1)
        self.assertEqual(len(self.mux._clients), 0)


# ---------------------------------------------------------------------------
# Integration tests — store-and-forward
# ---------------------------------------------------------------------------


class TestMuxStoreAndForward(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.companion = FakeCompanion()
        companion_port = await self.companion.start()

        fd, self.db_path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        self.store = MessageStore(self.db_path)

        self.listen_port = _get_free_port()
        self.mux = MeshCoreMux(
            companion_host="127.0.0.1",
            companion_port=companion_port,
            listen_host="127.0.0.1",
            listen_port=self.listen_port,
            queue_depth=64,
            store=self.store,
        )
        self.mux_task = asyncio.create_task(self.mux.run())
        await asyncio.wait_for(self.mux._companion_ready.wait(), timeout=2.0)

    async def asyncTearDown(self):
        self.mux_task.cancel()
        try:
            await asyncio.wait_for(self.mux_task, timeout=1.0)
        except (asyncio.CancelledError, Exception):
            pass
        await self.companion.stop()
        try:
            os.unlink(self.db_path)
        except FileNotFoundError:
            pass

    async def _wait_until(self, condition) -> None:
        async def poll():
            while not condition():
                await asyncio.sleep(0.01)

        await asyncio.wait_for(poll(), timeout=2.0)

    async def _connect(self, ip: str = "127.0.0.1"):
        expected = len(self.mux._clients) + 1
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", self.listen_port, local_addr=(ip, 0)
        )
        self.addCleanup(writer.close)
        await self._wait_until(lambda: len(self.mux._clients) == expected)
        return reader, writer

    async def _disconnect(self, writer) -> None:
        expected = len(self.mux._clients) - 1
        writer.close()
        await self._wait_until(lambda: len(self.mux._clients) == expected)

    async def _receive(self, reader) -> bytes:
        return await asyncio.wait_for(read_frame(reader, COMPANION_START), timeout=2.0)

    async def _assert_silent(self, reader) -> None:
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(read_frame(reader, COMPANION_START), timeout=0.2)

    async def _sync_reaches_companion(self, writer) -> None:
        """Send SYNC_NEXT_MESSAGE; it is only forwarded with an empty backlog."""
        expected = self.companion.received_frames + [SYNC]
        writer.write(SYNC)
        await self._wait_until(lambda: self.companion.received_frames == expected)

    async def test_live_message_is_persisted(self):
        reader, _ = await self._connect()
        frame = _companion_frame(7, b"persist me")
        await self.companion.send(frame)
        self.assertEqual(await self._receive(reader), frame)
        self.assertEqual((await self.store.next_undelivered("other"))[1], frame)

    async def test_one_stored_message_per_request(self):
        messages = [_companion_frame(7, f"missed {i}".encode()) for i in range(3)]
        for message in messages:
            await self.store.store(7, message)

        reader, writer = await self._connect()
        for message in messages:
            writer.write(SYNC)
            self.assertEqual(await self._receive(reader), message)
            await self._assert_silent(reader)
        # Requests answered from the store must not also pop the radio's queue.
        self.assertEqual(self.companion.received_frames, [])
        await self._sync_reaches_companion(writer)

    async def test_live_message_not_replayed_after_reconnect(self):
        reader, writer = await self._connect()
        frame = _companion_frame(17, b"live")
        await self.companion.send(frame)
        await self._receive(reader)
        await self._sync_reaches_companion(writer)  # confirms reception
        await self._disconnect(writer)

        reader, writer = await self._connect()
        await self._sync_reaches_companion(writer)
        await self._assert_silent(reader)

    async def test_unconfirmed_message_replayed_after_reconnect(self):
        _, writer = await self._connect()
        frame = _companion_frame(17, b"lost in transit")
        await self.companion.send(frame)
        await self._wait_until(lambda: any(self.mux._pending.values()))
        await self._disconnect(writer)
        self.assertEqual(self.mux._pending, {})

        reader, writer = await self._connect()
        writer.write(SYNC)
        self.assertEqual(await self._receive(reader), frame)

    async def test_any_client_frame_confirms_reception(self):
        reader, writer = await self._connect()
        await self.companion.send(_companion_frame(8, b"live"))
        await self._receive(reader)
        writer.write(_client_frame(22))
        await self._wait_until(lambda: len(self.companion.received_frames) == 1)
        self.assertIsNone(await self.store.next_undelivered("127.0.0.1"))

    async def test_live_message_does_not_hide_backlog(self):
        missed = _companion_frame(7, b"missed")
        live = _companion_frame(7, b"live")
        await self.store.store(7, missed)

        reader, writer = await self._connect()
        await self.companion.send(live)
        self.assertEqual(await self._receive(reader), live)
        writer.write(SYNC)
        self.assertEqual(await self._receive(reader), missed)
        await self._sync_reaches_companion(writer)

    async def test_absent_client_catches_up_on_message_read_by_another(self):
        reader_a, writer_a = await self._connect("127.0.0.1")
        frame = _companion_frame(16, b"read by A only")
        await self.companion.send(frame)
        await self._receive(reader_a)
        await self._sync_reaches_companion(writer_a)

        reader_b, writer_b = await self._connect("127.0.0.2")
        writer_b.write(SYNC)
        self.assertEqual(await self._receive(reader_b), frame)
        await self._assert_silent(reader_a)

    async def test_message_not_sent_twice_when_sync_races_with_live(self):
        reader, writer = await self._connect()
        frame = _companion_frame(7, b"racing")
        stored, release = asyncio.Event(), asyncio.Event()
        original = self.store.store

        async def slow_store(packet_type, data):
            packet_id = await original(packet_type, data)
            stored.set()
            await release.wait()
            return packet_id

        with patch.object(self.store, "store", slow_store):
            await self.companion.send(frame)
            await asyncio.wait_for(stored.wait(), timeout=2.0)
            writer.write(SYNC)  # committed, but not broadcast yet
            await self._assert_silent(reader)
            release.set()
            self.assertEqual(await self._receive(reader), frame)
        await self._assert_silent(reader)

    async def test_store_failure_does_not_stop_forwarding(self):
        reader, writer = await self._connect()
        frame = _companion_frame(7, b"still live")
        failing = AsyncMock(side_effect=sqlite3.OperationalError("disk full"))
        with patch.object(self.store, "store", failing), patch.object(
            self.store, "next_undelivered", failing
        ), self.assertLogs("mux", "ERROR"):
            await self.companion.send(frame)
            self.assertEqual(await self._receive(reader), frame)
            await self._sync_reaches_companion(writer)
        self.assertTrue(self.mux._companion_ready.is_set())

    async def test_failed_confirmation_is_retried(self):
        reader, writer = await self._connect()
        await self.companion.send(_companion_frame(7, b"live"))
        await self._receive(reader)
        failing = AsyncMock(side_effect=sqlite3.OperationalError("locked"))
        with patch.object(self.store, "mark_delivered", failing), self.assertLogs(
            "mux", "ERROR"
        ):
            await self._sync_reaches_companion(writer)
        self.assertIsNotNone(await self.store.next_undelivered("127.0.0.1"))
        await self._sync_reaches_companion(writer)
        self.assertIsNone(await self.store.next_undelivered("127.0.0.1"))

    async def test_non_storable_type_not_persisted(self):
        reader, writer = await asyncio.open_connection("127.0.0.1", self.listen_port)
        try:
            # Type 1 is not in STORABLE_TYPES
            frame = _companion_frame(1, b"ephemeral")
            await self.companion.send(frame)
            await asyncio.wait_for(read_frame(reader, COMPANION_START), timeout=2.0)
            await asyncio.sleep(0.05)

            self.assertIsNone(await self.store.next_undelivered("new_client"))
        finally:
            writer.close()
