"""Local dashboard server and SQLite API."""

import json
import os
import sqlite3
from contextlib import closing
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit


SERVICE_DIR = Path(__file__).resolve().parent
PUBLIC_DIR = SERVICE_DIR.parent / "dashboard" / "public"


def connect(database):
    connection = sqlite3.connect(database)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def initialize_database(database, demo_dir):
    database.parent.mkdir(parents=True, exist_ok=True)
    with closing(connect(database)) as connection:
        connection.executescript((SERVICE_DIR / "schema.sql").read_text(encoding="utf-8"))
        with connection:
            connection.execute("BEGIN IMMEDIATE")
            if connection.execute("SELECT 1 FROM farms LIMIT 1").fetchone():
                return
            overview, history, alerts = (
                json.loads((demo_dir / f"{name}.json").read_text(encoding="utf-8"))
                for name in ("overview", "history", "alerts")
            )
            farm = overview["farm"]
            connection.execute(
                "INSERT INTO farms VALUES (?, ?, ?)",
                (farm["farm_id"], farm["name"], overview["as_of"]),
            )
            for plot in overview["plots"]:
                block_id = plot["block_id"]
                connection.execute(
                    "INSERT INTO plots VALUES (?, ?, ?, ?, ?)",
                    (block_id, farm["farm_id"], plot["name"], plot["node_id"], plot["status"]),
                )
                series = history["plots"][block_id]
                connection.executemany(
                    "INSERT INTO readings VALUES (?, ?, ?, ?)",
                    ((block_id, *reading) for reading in zip(
                        history["hours"], series["moisture"], series["temperature"], strict=True
                    )),
                )
            connection.executemany(
                """INSERT INTO alerts (block_id, title, severity, detected_at, message)
                   VALUES (:block_id, :title, :severity, :detected_at, :message)""",
                alerts,
            )


def get_overview(connection):
    farm = dict(connection.execute("SELECT * FROM farms ORDER BY farm_id LIMIT 1").fetchone())
    plots = []
    for row in connection.execute("""
        SELECT p.block_id, p.name, p.node_id, p.status, r.measured_at, r.moisture, r.temperature
        FROM plots p
        LEFT JOIN readings r ON r.block_id = p.block_id AND r.measured_at = (
            SELECT MAX(measured_at) FROM readings
            WHERE block_id = p.block_id AND (moisture IS NOT NULL OR temperature IS NOT NULL)
        )
        WHERE p.farm_id = ?
        ORDER BY p.block_id
        """, (farm["farm_id"],)):
        plot = {field: row[field] for field in ("block_id", "name", "node_id", "status")}
        plot["latest"] = {
            "at": row["measured_at"], "moisture": row["moisture"], "temperature": row["temperature"]
        } if row["measured_at"] else None
        plots.append(plot)
    as_of = farm.pop("as_of")
    return {"farm": farm, "as_of": as_of, "plots": plots}


class DashboardHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, database, directory, **kwargs):
        self.database = database
        super().__init__(*args, directory=directory, **kwargs)

    def send_json(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlsplit(self.path).path
        if not path.startswith("/api/"):
            return super().do_GET()
        try:
            with closing(connect(self.database)) as connection:
                if path == "/api/health":
                    connection.execute("SELECT 1 FROM farms LIMIT 1").fetchone()
                    return self.send_json(200, {"status": "ok"})
                if path == "/api/overview":
                    return self.send_json(200, get_overview(connection))
                parts = path.split("/")
                if len(parts) == 4 and parts[2] == "plots":
                    return self.send_plot(connection, unquote(parts[3]))
                self.send_json(404, {"error": "Không tìm thấy endpoint."})
        except sqlite3.Error as error:
            self.log_error("Database read failed: %s", error)
            self.send_json(503, {"error": "Tạm thời không đọc được dữ liệu."})

    def send_plot(self, connection, block_id):
        if not connection.execute("SELECT 1 FROM plots WHERE block_id = ?", (block_id,)).fetchone():
            return self.send_json(404, {"error": "Không tìm thấy ô trồng."})
        readings = connection.execute("""
            SELECT measured_at, moisture, temperature FROM readings
            WHERE block_id = ? ORDER BY measured_at
            """, (block_id,)).fetchall()
        alerts = connection.execute("""
            SELECT alert_id, title, severity, detected_at, message, seen_at FROM alerts
            WHERE block_id = ? ORDER BY detected_at DESC
            """, (block_id,))
        self.send_json(200, {
            "hours": [reading["measured_at"] for reading in readings],
            "moisture": [reading["moisture"] for reading in readings],
            "temperature": [reading["temperature"] for reading in readings],
            "alerts": [dict(alert) for alert in alerts],
        })

    def do_POST(self):
        parts = urlsplit(self.path).path.split("/")
        if len(parts) != 5 or parts[1:3] != ["api", "alerts"] or parts[4] != "seen":
            return self.send_json(404, {"error": "Không tìm thấy endpoint."})
        if self.headers.get_content_type() != "application/json":
            return self.send_json(415, {"error": "Yêu cầu Content-Type application/json."})
        try:
            with closing(connect(self.database)) as connection, connection:
                alert = connection.execute("""
                    UPDATE alerts SET seen_at = COALESCE(seen_at, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
                    WHERE alert_id = ? RETURNING alert_id, seen_at
                    """, (parts[3],)).fetchone()
            if alert is None:
                return self.send_json(404, {"error": "Không tìm thấy cảnh báo."})
            self.send_json(200, dict(alert))
        except sqlite3.Error as error:
            self.log_error("Database update failed: %s", error)
            self.send_json(503, {"error": "Tạm thời không lưu được thao tác."})


def main():
    database = Path(os.environ.get("DASHBOARD_DB_PATH", SERVICE_DIR / "instance" / "dashboard.sqlite3"))
    host = os.environ.get("DASHBOARD_HOST", "127.0.0.1")
    port = int(os.environ.get("DASHBOARD_PORT", "8000"))
    initialize_database(database, PUBLIC_DIR / "demo")
    handler = partial(DashboardHandler, database=database, directory=PUBLIC_DIR)
    with ThreadingHTTPServer((host, port), handler) as server:
        print(f"Dashboard listening at http://{host}:{server.server_port}/", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
