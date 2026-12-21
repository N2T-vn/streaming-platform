"""A tiny stand-in for AWS IoT Core used by the tests: MQTT 3.1.1 over mutual TLS.

Behaves like the AgriStream IoT Policy and rules:
  - CONNECT is refused (connection closed) unless the client ID equals the certificate's CN (thing name);
  - PUBLISH outside agristream/<client id>/* closes the connection without PUBACK;
  - accepted messages get ingest_client_id and iot_received_at_ms, like the rule SQL, and are kept
    per stream in `received`.
"""

from __future__ import annotations

import json
import socket
import ssl
import struct
import subprocess
import threading
import time
from pathlib import Path
from typing import Dict, List

from cloudbench.mqtt import split_packets


def make_pki(directory: Path, farms: List[str]) -> Dict[str, str]:
    """CA, a server certificate for localhost and one client certificate per farm (CN = farm)."""
    directory.mkdir(parents=True, exist_ok=True)

    def run(*args: str) -> None:
        subprocess.run(args, check=True, capture_output=True, cwd=directory)

    run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=test-ca",
        "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout", "ca.key", "-out", "AmazonRootCA1.pem")
    leaf = "basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nauthorityKeyIdentifier=keyid\n"
    (directory / "server.ext").write_text(leaf + "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n")
    (directory / "client.ext").write_text(leaf + "extendedKeyUsage=clientAuth\n")
    run("openssl", "req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost", "-keyout", "server.key", "-out", "server.csr")
    run("openssl", "x509", "-req", "-in", "server.csr", "-CA", "AmazonRootCA1.pem", "-CAkey", "ca.key", "-CAcreateserial",
        "-days", "2", "-extfile", "server.ext", "-out", "server.crt")
    for farm in farms:
        run("openssl", "req", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={farm}", "-keyout", f"{farm}.private.key",
            "-out", f"{farm}.csr")
        run("openssl", "x509", "-req", "-in", f"{farm}.csr", "-CA", "AmazonRootCA1.pem", "-CAkey", "ca.key",
            "-CAcreateserial", "-days", "2", "-extfile", "client.ext", "-out", f"{farm}.cert.pem")
    return {"ca": str(directory / "AmazonRootCA1.pem"), "cert": str(directory / "server.crt"), "key": str(directory / "server.key")}


class FakeIot:
    def __init__(self, pki: Dict[str, str], ack_delay: float = 0.0):
        self.context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cafile=pki["ca"])
        self.context.load_cert_chain(pki["cert"], pki["key"])
        self.context.verify_mode = ssl.CERT_REQUIRED
        self.ack_delay = ack_delay
        self.listener = socket.socket()
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.port = self.listener.getsockname()[1]
        self.lock = threading.Lock()
        self.received: Dict[str, List[dict]] = {}
        self.denied: List[str] = []
        self.refused: List[str] = []
        self.publishes = 0
        self.running = True
        threading.Thread(target=self._accept, daemon=True).start()

    def close(self) -> None:
        self.running = False
        self.listener.close()

    def _accept(self) -> None:
        while self.running:
            try:
                raw, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(raw,), daemon=True).start()

    def _serve(self, raw: socket.socket) -> None:
        try:
            conn = self.context.wrap_socket(raw, server_side=True)
        except (ssl.SSLError, OSError):
            raw.close()
            return
        thing = dict(item[0] for item in conn.getpeercert()["subject"])["commonName"]
        buffer = bytearray()
        client_id = None
        try:
            while True:
                chunk = conn.recv(65536)
                if not chunk:
                    return
                buffer.extend(chunk)
                for header, body in split_packets(buffer):
                    kind = header >> 4
                    if kind == 1:  # CONNECT
                        length = struct.unpack("!H", body[10:12])[0]
                        client_id = body[12:12 + length].decode()
                        if client_id != thing:
                            self.refused.append(client_id)
                            conn.close()
                            return
                        conn.sendall(bytes([0x20, 0x02, 0x00, 0x00]))
                    elif kind == 3:  # PUBLISH (QoS 1)
                        length = struct.unpack("!H", body[:2])[0]
                        topic = body[2:2 + length].decode()
                        packet_id = body[2 + length:4 + length]
                        payload = json.loads(body[4 + length:])
                        parts = topic.split("/")
                        if len(parts) != 3 or parts[0] != "agristream" or parts[1] != client_id:
                            self.denied.append(topic)
                            conn.close()
                            return
                        payload["ingest_client_id"] = client_id
                        payload["iot_received_at_ms"] = int(time.time() * 1000)
                        with self.lock:
                            self.received.setdefault(parts[2], []).append(payload)
                            self.publishes += 1
                        if self.ack_delay:
                            time.sleep(self.ack_delay)
                        conn.sendall(bytes([0x40, 0x02]) + packet_id)
                    elif kind == 12:  # PINGREQ
                        conn.sendall(bytes([0xD0, 0x00]))
                    elif kind == 14:  # DISCONNECT
                        conn.close()
                        return
        except (OSError, ValueError):
            return
