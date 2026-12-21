"""Minimal MQTT 3.1.1 client over mutual TLS, standard library only (CloudShell has no paho).

Only what a farm gateway needs: CONNECT with a client ID, PUBLISH at QoS 1 with a window of
unacknowledged messages, PUBACK tracking (for the per-message acknowledgement latency), PINGREQ
keepalive and DISCONNECT. AWS IoT Core closes the connection when a policy denies a CONNECT or a
PUBLISH; that shows up as ``closed`` with the messages still in flight counted as not acknowledged.
"""

from __future__ import annotations

import select
import socket
import ssl
import struct
import threading
import time
from typing import Callable, Dict, Optional, Tuple

CONNACK_CODES = {
    0: "accepted",
    1: "unacceptable protocol version",
    2: "identifier rejected",
    3: "server unavailable",
    4: "bad user name or password",
    5: "not authorized",
}


class MqttError(RuntimeError):
    pass


def encode_length(length: int) -> bytes:
    """MQTT variable-length 'remaining length' field."""
    if length < 0 or length > 268_435_455:
        raise ValueError("remaining length out of range")
    out = bytearray()
    while True:
        byte, length = length % 128, length // 128
        out.append(byte | (0x80 if length else 0))
        if not length:
            return bytes(out)


def encode_string(text: str) -> bytes:
    data = text.encode("utf-8")
    return struct.pack("!H", len(data)) + data


def connect_packet(client_id: str, keepalive: int, clean_session: bool = True) -> bytes:
    variable = encode_string("MQTT") + bytes([4, 0x02 if clean_session else 0x00]) + struct.pack("!H", keepalive)
    payload = encode_string(client_id)
    body = variable + payload
    return bytes([0x10]) + encode_length(len(body)) + body


def publish_packet(topic: str, payload: bytes, packet_id: int, dup: bool = False) -> bytes:
    body = encode_string(topic) + struct.pack("!H", packet_id) + payload
    return bytes([0x32 | (0x08 if dup else 0)]) + encode_length(len(body)) + body


PINGREQ = bytes([0xC0, 0x00])
DISCONNECT = bytes([0xE0, 0x00])


def split_packets(buffer: bytearray):
    """Remove complete packets from the front of buffer; return [(header byte, body)]."""
    packets = []
    while len(buffer) >= 2:
        multiplier, length, index = 1, 0, 1
        while True:
            if index >= len(buffer):
                return packets  # length field incomplete
            byte = buffer[index]
            length += (byte & 0x7F) * multiplier
            index += 1
            if not byte & 0x80:
                break
            multiplier *= 128
            if index > 4:
                raise ValueError("malformed remaining length")
        if len(buffer) < index + length:
            return packets
        packets.append((buffer[0], bytes(buffer[index:index + length])))
        del buffer[:index + length]
    return packets


class Gateway:
    """One MQTT/TLS connection acting as one farm gateway.

    A single network thread owns the TLS socket (OpenSSL objects are not safe for concurrent
    reads and writes). publish() queues a packet and returns at once unless ``window`` messages
    already wait for PUBACK; then it waits (back-pressure). on_ack(tag, latency_seconds) is called
    from the network thread with the tag given to publish().
    """

    def __init__(self, client_id: str, host: str, port: int, ca_file: str, cert_file: str, key_file: str,
                 keepalive: int = 60, timeout: float = 10.0, window: int = 50,
                 on_ack: Optional[Callable[[object, float], None]] = None,
                 context: Optional[ssl.SSLContext] = None):
        self.client_id = client_id
        self.timeout = timeout
        self.window = window
        self.on_ack = on_ack
        self.keepalive = keepalive
        self.closed = threading.Event()
        self.close_reason: Optional[str] = None
        self._lock = threading.Condition()
        self._inflight: Dict[int, Tuple[float, object]] = {}
        self._outgoing: list = []
        self._next_id = 0

        if context is None:
            context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=ca_file)
            context.load_cert_chain(cert_file, key_file)
        raw = socket.create_connection((host, port), timeout=timeout)
        try:
            self.sock = context.wrap_socket(raw, server_hostname=host)
            self.sock.sendall(connect_packet(client_id, keepalive))
            buffer = bytearray()
            packets: list = []
            while not packets:
                chunk = self.sock.recv(4096)
                if not chunk:
                    raise MqttError(f"{client_id}: connection closed before CONNACK (not authorized?)")
                buffer.extend(chunk)
                packets = split_packets(buffer)
        except (OSError, ssl.SSLError) as error:
            raw.close()
            raise MqttError(f"{client_id}: cannot connect to {host}:{port} ({error})") from error
        except MqttError:
            raw.close()
            raise
        header, body = packets[0]
        if header >> 4 != 2 or len(body) < 2:
            self.sock.close()
            raise MqttError(f"{client_id}: expected CONNACK, got packet type {header >> 4}")
        if body[1] != 0:
            self.sock.close()
            raise MqttError(f"{client_id}: connection refused ({CONNACK_CODES.get(body[1], body[1])})")
        self._buffer = buffer
        self._wake_r, self._wake_w = socket.socketpair()
        self._wake_r.setblocking(False)
        self._thread = threading.Thread(target=self._loop, name=f"mqtt-{client_id}", daemon=True)
        self._thread.start()

    # -- network thread -------------------------------------------------------------------------------
    def _wake(self) -> None:
        try:
            self._wake_w.send(b"x")
        except OSError:
            pass

    def _loop(self) -> None:
        last_ping = time.monotonic()
        try:
            while not self.closed.is_set():
                with self._lock:
                    data = b"".join(self._outgoing)
                    self._outgoing.clear()
                if data:
                    self.sock.sendall(data)
                if time.monotonic() - last_ping > self.keepalive / 2:
                    self.sock.sendall(PINGREQ)
                    last_ping = time.monotonic()
                readable = self.sock.pending() > 0
                if not readable:
                    ready, _, _ = select.select([self.sock, self._wake_r], [], [], 1.0)
                    if self._wake_r in ready:
                        try:
                            while self._wake_r.recv(4096):
                                pass
                        except BlockingIOError:
                            pass
                    readable = self.sock in ready
                if not readable:
                    continue
                chunk = self.sock.recv(65536)
                if not chunk:
                    raise ConnectionError("connection closed by server")
                self._buffer.extend(chunk)
                for header, body in split_packets(self._buffer):
                    if header >> 4 == 4 and len(body) >= 2:  # PUBACK
                        packet_id = struct.unpack("!H", body[:2])[0]
                        with self._lock:
                            entry = self._inflight.pop(packet_id, None)
                            self._lock.notify_all()
                        if entry is not None and self.on_ack is not None:
                            self.on_ack(entry[1], time.monotonic() - entry[0])
        except (OSError, ConnectionError, ValueError, ssl.SSLError) as error:
            if not self.closed.is_set():
                self.close_reason = str(error) or type(error).__name__
        finally:
            self.closed.set()
            with self._lock:
                self._lock.notify_all()

    # -- API ------------------------------------------------------------------------------------------
    def publish(self, topic: str, payload: bytes, tag: object = None) -> int:
        """Queue one QoS 1 PUBLISH; return its packet id. Raises MqttError when the connection is gone."""
        with self._lock:
            deadline = time.monotonic() + self.timeout
            while len(self._inflight) >= self.window and not self.closed.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise MqttError(f"{self.client_id}: {self.window} messages without PUBACK for {self.timeout}s")
                self._lock.wait(remaining)
            if self.closed.is_set():
                raise MqttError(f"{self.client_id}: connection closed ({self.close_reason or 'by server'})")
            self._next_id = self._next_id % 65535 + 1
            while self._next_id in self._inflight:
                self._next_id = self._next_id % 65535 + 1
            packet_id = self._next_id
            self._inflight[packet_id] = (time.monotonic(), tag)
            self._outgoing.append(publish_packet(topic, payload, packet_id))
        self._wake()
        return packet_id

    def inflight(self) -> int:
        with self._lock:
            return len(self._inflight)

    def drain(self, timeout: float) -> int:
        """Wait until every PUBACK arrived or timeout; return the number still unacknowledged."""
        deadline = time.monotonic() + timeout
        with self._lock:
            while self._inflight and not self.closed.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._lock.wait(remaining)
            return len(self._inflight)

    def close(self) -> None:
        if not self.closed.is_set():
            with self._lock:
                self._outgoing.append(DISCONNECT)
            self._wake()
            time.sleep(0.05)
        self.closed.set()
        self._wake()
        self._thread.join(timeout=2)
        for item in (self.sock, self._wake_r, self._wake_w):
            try:
                item.close()
            except OSError:
                pass
