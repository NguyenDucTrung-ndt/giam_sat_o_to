"""Hệ thống mô phỏng trao đổi thông tin giữa Ô tô (Client) và Trung tâm giám sát (Server).

Phiên bản gộp 1 file duy nhất (Python 3.11+ thư viện chuẩn + SQLite, không cần pip install).
Bao gồm đầy đủ:
  - 2a. IPC: TCP (yêu cầu bảo dưỡng & ACK) và UDP (dữ liệu cảm biến)
  - 2b. RPC: XML-RPC (tốc độ TB, mức tiêu thụ nhiên liệu, thời gian dự kiến)
  - 2c. Hướng thông điệp: Direct tạm thời, Persistent Queue (SQLite FIFO), Pub/Sub
  - 2d. Hướng dòng: Stream TCP liên tục + Live Web Dashboard (HTTP/SSE)
  - Bước 3: Kiểm thử Kịch bản 1 (all online), Kịch bản 2 (offline -> reconnect), Benchmark
"""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import asdict, dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
from pathlib import Path
import queue
import random
import signal
import socket
from socketserver import ThreadingMixIn
import sqlite3
import statistics
import sys
import tempfile
import threading
import time
from typing import Any, Callable
import unittest
from urllib.request import urlopen
import uuid
from xmlrpc.client import ServerProxy
from xmlrpc.server import SimpleXMLRPCRequestHandler, SimpleXMLRPCServer

for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        try:
            _stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass


# ==========================================================================

# CẤU HÌNH HỆ THỐNG

# ==========================================================================

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)

HOST = "127.0.0.1"

# 2a. IPC ports
TCP_MAINTENANCE_PORT = 9001
UDP_TELEMETRY_PORT = 9002

# 2b. RPC port (XML-RPC)
RPC_PORT = 9003

# 2c. Message-Oriented Broker port (Direct, Persistent Queue, Pub/Sub)
BROKER_PORT = 9004

# 2d. Stream-Oriented ports
STREAM_TCP_PORT = 9005
DASHBOARD_HTTP_PORT = 8080

# Persistence
QUEUE_DB_PATH = DATA_DIR / "message_queue.db"

# Alert thresholds
THRESHOLDS = {
    "engine_temp_high": 105.0,     # °C
    "fuel_level_low": 15.0,        # %
    "tire_pressure_low": 28.0,     # PSI
    "tire_pressure_high": 38.0,    # PSI
    "speed_high": 120.0,           # km/h
}

# Default vehicle parameters for RPC estimation
DEFAULT_TANK_CAPACITY_LITERS = 50.0
DEFAULT_CONSUMPTION_L_PER_100KM = 7.5

# ==========================================================================

# GIAO DIỆN WEB DASHBOARD THỜI GIAN THỰC (EMBEDDED HTML/CSS/JS)

# ==========================================================================

DASHBOARD_HTML = '<!DOCTYPE html>\n<html lang="vi">\n<head>\n  <meta charset="UTF-8" />\n  <meta name="viewport" content="width=device-width, initial-scale=1.0" />\n  <title>Trung tâm giám sát ô tô — Real-time Dashboard</title>\n  <style>\n    :root {\n      --bg: #0f172a;\n      --panel: #1e293b;\n      --panel-2: #162032;\n      --border: #334155;\n      --text: #e2e8f0;\n      --muted: #94a3b8;\n      --accent: #38bdf8;\n      --ok: #22c55e;\n      --warn: #f59e0b;\n      --danger: #ef4444;\n      --purple: #a78bfa;\n    }\n    * { box-sizing: border-box; }\n    body {\n      margin: 0;\n      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;\n      background: var(--bg);\n      color: var(--text);\n      line-height: 1.45;\n    }\n    header {\n      display: flex;\n      justify-content: space-between;\n      align-items: center;\n      padding: 16px 24px;\n      border-bottom: 1px solid var(--border);\n      background: #0b1220;\n    }\n    header h1 { margin: 0; font-size: 18px; letter-spacing: 0.2px; }\n    .badge {\n      display: inline-flex;\n      align-items: center;\n      gap: 8px;\n      padding: 5px 12px;\n      border-radius: 999px;\n      font-size: 12px;\n      font-weight: 600;\n      background: #132a1d;\n      color: var(--ok);\n      border: 1px solid #1e5631;\n    }\n    .badge.offline { background: #2d1619; color: var(--danger); border-color: #7f1d1d; }\n    .dot { width: 8px; height: 8px; border-radius: 50%; background: currentColor; }\n    main { padding: 20px 24px; max-width: 1400px; margin: 0 auto; display: grid; gap: 18px; }\n    .metrics-grid {\n      display: grid;\n      grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));\n      gap: 12px;\n    }\n    .metric {\n      background: var(--panel);\n      border: 1px solid var(--border);\n      border-radius: 10px;\n      padding: 12px 14px;\n    }\n    .metric .label { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.5px; }\n    .metric .value { font-size: 22px; font-weight: 700; margin-top: 4px; color: var(--accent); }\n    .cars-grid {\n      display: grid;\n      grid-template-columns: repeat(auto-fit, minmax(290px, 1fr));\n      gap: 14px;\n    }\n    .panel {\n      background: var(--panel);\n      border: 1px solid var(--border);\n      border-radius: 12px;\n      padding: 16px;\n    }\n    .panel h2 { margin: 0 0 12px 0; font-size: 14px; color: #cbd5e1; text-transform: uppercase; letter-spacing: 0.6px; }\n    .car-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; }\n    .car-id { font-weight: 700; font-size: 16px; color: #fff; }\n    .tag {\n      font-size: 11px; padding: 2px 8px; border-radius: 6px;\n      background: var(--panel-2); color: var(--accent); border: 1px solid var(--border);\n    }\n    .stats { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; }\n    .stat { background: var(--panel-2); padding: 8px 10px; border-radius: 8px; }\n    .stat span { display: block; font-size: 11px; color: var(--muted); }\n    .stat strong { font-size: 16px; }\n    .stat.warn strong { color: var(--warn); }\n    .stat.danger strong { color: var(--danger); }\n    .charts { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }\n    canvas { width: 100%; height: 190px; background: var(--panel-2); border-radius: 8px; display: block; }\n    .two-col { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }\n    .list { max-height: 260px; overflow-y: auto; display: flex; flex-direction: column; gap: 8px; }\n    .item {\n      background: var(--panel-2);\n      border: 1px solid #263449;\n      border-radius: 8px;\n      padding: 8px 10px;\n      font-size: 12.5px;\n    }\n    .item .meta { display: flex; justify-content: space-between; color: var(--muted); font-size: 11px; margin-bottom: 3px; }\n    .cat { font-weight: 700; padding: 1px 6px; border-radius: 4px; font-size: 10px; background: #1e3a5f; color: var(--accent); }\n    .cat.TCP { background: #1c3a2e; color: var(--ok); }\n    .cat.PUBSUB { background: #3b2a14; color: var(--warn); }\n    .cat.QUEUE { background: #2d224b; color: var(--purple); }\n    .cat.DIRECT { background: #3f1d2e; color: #f472b6; }\n    .cat.RPC { background: #17344a; color: #38bdf8; }\n    .empty { color: var(--muted); font-size: 13px; padding: 12px 0; }\n    @media (max-width: 900px) {\n      .charts, .two-col { grid-template-columns: 1fr; }\n    }\n  </style>\n</head>\n<body>\n  <header>\n    <div>\n      <h1>🚗 Trung tâm Giám sát Ô tô — Hệ thống Phân tán</h1>\n      <div style="font-size:12px;color:var(--muted);">IPC (TCP/UDP) · RPC (XML-RPC) · Direct/Queue/Pub-Sub · Stream (TCP/SSE)</div>\n    </div>\n    <div id="connBadge" class="badge"><span class="dot"></span> Đang kết nối SSE…</div>\n  </header>\n\n  <main>\n    <section class="metrics-grid" id="metricsGrid"></section>\n\n    <section class="panel">\n      <h2>Trạng thái các ô tô (Realtime)</h2>\n      <div class="cars-grid" id="carsGrid"><div class="empty">Chưa có dữ liệu xe. Hãy chạy car_client.py hoặc demo_runner.py.</div></div>\n    </section>\n\n    <section class="charts">\n      <div class="panel">\n        <h2>Biểu đồ Tốc độ (km/h)</h2>\n        <canvas id="speedChart" width="600" height="190"></canvas>\n      </div>\n      <div class="panel">\n        <h2>Biểu đồ Nhiệt độ động cơ (°C)</h2>\n        <canvas id="tempChart" width="600" height="190"></canvas>\n      </div>\n    </section>\n\n    <section class="two-col">\n      <div class="panel">\n        <h2>Yêu cầu bảo dưỡng (TCP) &amp; Kết quả RPC</h2>\n        <div class="list" id="ticketList"><div class="empty">Chưa có yêu cầu bảo dưỡng.</div></div>\n      </div>\n      <div class="panel">\n        <h2>Nhật ký trao đổi (Direct / Queue / Pub-Sub / Stream)</h2>\n        <div class="list" id="eventLog"><div class="empty">Chưa có sự kiện nào.</div></div>\n      </div>\n    </section>\n  </main>\n\n  <script>\n    const state = { cars: {}, history: {}, tickets: [], logs: [], metrics: {}, broker: {} };\n    const colors = ["#38bdf8", "#22c55e", "#f59e0b", "#a78bfa", "#f472b6"];\n\n    function fmtTime(ts) {\n      if (!ts) return "";\n      const d = new Date(ts * 1000);\n      return d.toLocaleTimeString("vi-VN", { hour12: false });\n    }\n\n    function renderMetrics() {\n      const m = state.metrics || {};\n      const items = [\n        ["TCP Tickets", m.tcp_maintenance_requests ?? 0],\n        ["UDP Packets", m.udp_packets_received ?? 0],\n        ["RPC Calls", m.rpc_calls ?? 0],\n        ["Direct (OK/Drop)", `${m.direct_delivered ?? 0}/${m.direct_dropped_offline ?? 0}`],\n        ["Queue (Wait/Done)", `${m.queue_pending ?? 0}/${m.queue_delivered ?? 0}`],\n        ["Pub/Sub Sent", m.pubsub_published ?? 0],\n        ["Stream Frames", m.stream_frames_received ?? 0],\n        ["Stream FPS", m.stream_fps ?? 0],\n      ];\n      document.getElementById("metricsGrid").innerHTML = items.map(([k, v]) =>\n        `<div class="metric"><div class="label">${k}</div><div class="value">${v}</div></div>`\n      ).join("");\n    }\n\n    function renderCars() {\n      const ids = Object.keys(state.cars).sort();\n      const el = document.getElementById("carsGrid");\n      if (!ids.length) {\n        el.innerHTML = `<div class="empty">Chưa có dữ liệu xe.</div>`;\n        return;\n      }\n      el.innerHTML = ids.map((id) => {\n        const c = state.cars[id];\n        const tempCls = c.engine_temp >= 105 ? "danger" : c.engine_temp >= 98 ? "warn" : "";\n        const fuelCls = c.fuel_level <= 15 ? "danger" : c.fuel_level <= 25 ? "warn" : "";\n        const tireCls = (c.tire_pressure <= 28 || c.tire_pressure >= 38) ? "warn" : "";\n        const spdCls = c.speed >= 120 ? "warn" : "";\n        return `\n          <div class="panel" style="background:var(--panel-2);padding:14px;">\n            <div class="car-header">\n              <span class="car-id">${c.car_id}</span>\n              <span class="tag">${(c.source || "").toUpperCase()} · ${c.latency_ms ?? 0} ms</span>\n            </div>\n            <div class="stats">\n              <div class="stat ${spdCls}"><span>Tốc độ</span><strong>${Number(c.speed).toFixed(1)} km/h</strong></div>\n              <div class="stat ${tempCls}"><span>Nhiệt độ động cơ</span><strong>${Number(c.engine_temp).toFixed(1)} °C</strong></div>\n              <div class="stat ${fuelCls}"><span>Nhiên liệu</span><strong>${Number(c.fuel_level).toFixed(1)} %</strong></div>\n              <div class="stat ${tireCls}"><span>Áp suất lốp</span><strong>${Number(c.tire_pressure).toFixed(1)} PSI</strong></div>\n            </div>\n          </div>`;\n      }).join("");\n    }\n\n    function drawChart(canvasId, field, minV, maxV, threshold) {\n      const canvas = document.getElementById(canvasId);\n      const ctx = canvas.getContext("2d");\n      const w = canvas.width, h = canvas.height;\n      ctx.clearRect(0, 0, w, h);\n\n      // Grid lines\n      ctx.strokeStyle = "#263449";\n      ctx.lineWidth = 1;\n      for (let i = 1; i <= 4; i++) {\n        const y = (h / 5) * i;\n        ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(w, y); ctx.stroke();\n      }\n\n      if (threshold !== null) {\n        const ty = h - ((threshold - minV) / (maxV - minV)) * (h - 20) - 10;\n        ctx.strokeStyle = "rgba(239, 68, 68, 0.7)";\n        ctx.setLineDash([5, 5]);\n        ctx.beginPath(); ctx.moveTo(0, ty); ctx.lineTo(w, ty); ctx.stroke();\n        ctx.setLineDash([]);\n      }\n\n      const ids = Object.keys(state.history).sort();\n      ids.forEach((id, idx) => {\n        const pts = state.history[id] || [];\n        if (pts.length < 2) return;\n        ctx.strokeStyle = colors[idx % colors.length];\n        ctx.lineWidth = 2.2;\n        ctx.beginPath();\n        pts.forEach((p, i) => {\n          const x = (i / Math.max(1, 39)) * (w - 20) + 10;\n          const val = Math.max(minV, Math.min(maxV, Number(p[field])));\n          const y = h - ((val - minV) / (maxV - minV)) * (h - 20) - 10;\n          if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);\n        });\n        ctx.stroke();\n\n        ctx.fillStyle = colors[idx % colors.length];\n        ctx.font = "11px sans-serif";\n        ctx.fillText(id, 12 + idx * 72, 16);\n      });\n    }\n\n    function renderTickets() {\n      const el = document.getElementById("ticketList");\n      if (!state.tickets.length) {\n        el.innerHTML = `<div class="empty">Chưa có yêu cầu bảo dưỡng.</div>`;\n        return;\n      }\n      el.innerHTML = state.tickets.slice(0, 15).map((t) => `\n        <div class="item">\n          <div class="meta"><span><span class="cat TCP">TCP</span> ${t.ticket_id} · ${t.car_id}</span><span>${fmtTime(t.created_at)}</span></div>\n          <div>${t.issue} — <strong>${t.status}</strong> (ETA ${t.eta_minutes} phút, ${t.assigned_station})</div>\n        </div>\n      `).join("");\n    }\n\n    function renderLogs() {\n      const el = document.getElementById("eventLog");\n      if (!state.logs.length) {\n        el.innerHTML = `<div class="empty">Chưa có sự kiện nào.</div>`;\n        return;\n      }\n      el.innerHTML = state.logs.slice(0, 30).map((l) => `\n        <div class="item">\n          <div class="meta"><span><span class="cat ${l.category}">${l.category}</span></span><span>${fmtTime(l.ts)}</span></div>\n          <div>${l.message}</div>\n        </div>\n      `).join("");\n    }\n\n    function renderAll() {\n      renderMetrics();\n      renderCars();\n      drawChart("speedChart", "speed", 0, 150, 120);\n      drawChart("tempChart", "engine_temp", 60, 125, 105);\n      renderTickets();\n      renderLogs();\n    }\n\n    const badge = document.getElementById("connBadge");\n    const es = new EventSource("/api/events");\n    es.onopen = () => {\n      badge.className = "badge";\n      badge.innerHTML = `<span class="dot"></span> Realtime SSE Connected`;\n    };\n    es.onerror = () => {\n      badge.className = "badge offline";\n      badge.innerHTML = `<span class="dot"></span> Mất kết nối SSE`;\n    };\n    es.addEventListener("snapshot", (e) => {\n      const snap = JSON.parse(e.data);\n      state.cars = snap.cars || {};\n      state.history = snap.history || {};\n      state.tickets = snap.maintenance_tickets || [];\n      state.logs = snap.event_log || [];\n      state.metrics = snap.metrics || {};\n      state.broker = snap.broker || {};\n      renderAll();\n    });\n    es.addEventListener("telemetry", (e) => {\n      const t = JSON.parse(e.data);\n      state.cars[t.car_id] = t;\n      if (!state.history[t.car_id]) state.history[t.car_id] = [];\n      state.history[t.car_id].push(t);\n      if (state.history[t.car_id].length > 40) state.history[t.car_id].shift();\n      renderCars();\n      drawChart("speedChart", "speed", 0, 150, 120);\n      drawChart("tempChart", "engine_temp", 60, 125, 105);\n    });\n    es.addEventListener("maintenance", (e) => {\n      state.tickets.unshift(JSON.parse(e.data));\n      renderTickets();\n    });\n    es.addEventListener("log", (e) => {\n      state.logs.unshift(JSON.parse(e.data));\n      if (state.logs.length > 50) state.logs.pop();\n      renderLogs();\n    });\n    es.addEventListener("metrics", (e) => {\n      const data = JSON.parse(e.data);\n      state.metrics = data.metrics || state.metrics;\n      state.broker = data.broker || state.broker;\n      renderMetrics();\n    });\n  </script>\n</body>\n</html>\n'

# ==========================================================================

# MÔ HÌNH DỮ LIỆU & TIỆN ÍCH

# ==========================================================================

@dataclass
class CarTelemetry:
    """Operational snapshot of a single car."""

    car_id: str
    speed: float          # km/h
    engine_temp: float    # °C
    fuel_level: float     # % (0..100)
    tire_pressure: float  # PSI
    timestamp: float = field(default_factory=time.time)
    seq: int = 0
    source: str = "stream"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CarTelemetry":
        return cls(
            car_id=str(data["car_id"]),
            speed=float(data["speed"]),
            engine_temp=float(data["engine_temp"]),
            fuel_level=float(data["fuel_level"]),
            tire_pressure=float(data["tire_pressure"]),
            timestamp=float(data.get("timestamp", time.time())),
            seq=int(data.get("seq", 0)),
            source=str(data.get("source", "unknown")),
        )

    def detect_alerts(self) -> list[dict[str, Any]]:
        """Return warning events whenever telemetry violates configured thresholds."""
        alerts: list[dict[str, Any]] = []
        if self.engine_temp >= THRESHOLDS["engine_temp_high"]:
            alerts.append(
                {
                    "topic": "alerts.overheat",
                    "severity": "CRITICAL",
                    "car_id": self.car_id,
                    "metric": "engine_temp",
                    "value": self.engine_temp,
                    "threshold": THRESHOLDS["engine_temp_high"],
                    "message": f"Động cơ xe {self.car_id} quá nhiệt: {self.engine_temp:.1f}°C",
                    "timestamp": self.timestamp,
                }
            )
        if self.fuel_level <= THRESHOLDS["fuel_level_low"]:
            alerts.append(
                {
                    "topic": "alerts.low_fuel",
                    "severity": "WARNING",
                    "car_id": self.car_id,
                    "metric": "fuel_level",
                    "value": self.fuel_level,
                    "threshold": THRESHOLDS["fuel_level_low"],
                    "message": f"Xe {self.car_id} sắp hết nhiên liệu: {self.fuel_level:.1f}%",
                    "timestamp": self.timestamp,
                }
            )
        if (
            self.tire_pressure <= THRESHOLDS["tire_pressure_low"]
            or self.tire_pressure >= THRESHOLDS["tire_pressure_high"]
        ):
            alerts.append(
                {
                    "topic": "alerts.tire_pressure",
                    "severity": "WARNING",
                    "car_id": self.car_id,
                    "metric": "tire_pressure",
                    "value": self.tire_pressure,
                    "threshold": (
                        THRESHOLDS["tire_pressure_low"]
                        if self.tire_pressure <= THRESHOLDS["tire_pressure_low"]
                        else THRESHOLDS["tire_pressure_high"]
                    ),
                    "message": f"Áp suất lốp xe {self.car_id} bất thường: {self.tire_pressure:.1f} PSI",
                    "timestamp": self.timestamp,
                }
            )
        if self.speed >= THRESHOLDS["speed_high"]:
            alerts.append(
                {
                    "topic": "alerts.overspeed",
                    "severity": "WARNING",
                    "car_id": self.car_id,
                    "metric": "speed",
                    "value": self.speed,
                    "threshold": THRESHOLDS["speed_high"],
                    "message": f"Xe {self.car_id} vượt tốc độ: {self.speed:.1f} km/h",
                    "timestamp": self.timestamp,
                }
            )
        return alerts


def topic_matches(pattern: str, topic: str) -> bool:
    """Match exact topics or simple prefix wildcards like 'alerts.*' or '*'."""
    if pattern == "*" or pattern == topic:
        return True
    if pattern.endswith(".*"):
        prefix = pattern[:-1]
        return topic.startswith(prefix)
    return False

# ==========================================================================

# LƯU TRỮ TRẠNG THÁI THREAD-SAFE & SQLITE PERSISTENT QUEUE

# ==========================================================================

class MonitoringState:
    """Holds live fleet state, maintenance records, metrics, and SSE event listeners."""

    def __init__(self, db_path: Path, history_limit: int = 120) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.history_limit = history_limit
        self._lock = threading.RLock()
        self._db_lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_db()

        # Live telemetry state per car_id
        self.cars: dict[str, dict[str, Any]] = {}
        self.history: dict[str, deque[dict[str, Any]]] = {}
        self.maintenance_tickets: deque[dict[str, Any]] = deque(maxlen=100)
        self.event_log: deque[dict[str, Any]] = deque(maxlen=200)
        self.rpc_log: deque[dict[str, Any]] = deque(maxlen=100)

        # Protocol metrics
        self.metrics: dict[str, Any] = {
            "tcp_maintenance_requests": 0,
            "udp_packets_received": 0,
            "udp_packets_dropped_est": 0,
            "udp_last_latency_ms": 0.0,
            "rpc_calls": 0,
            "direct_sent": 0,
            "direct_delivered": 0,
            "direct_dropped_offline": 0,
            "queue_enqueued": 0,
            "queue_delivered": 0,
            "pubsub_published": 0,
            "pubsub_deliveries": 0,
            "stream_frames_received": 0,
            "stream_active_connections": 0,
            "stream_last_latency_ms": 0.0,
        }
        self._udp_last_seq: dict[str, int] = {}
        self._stream_frame_times: deque[float] = deque(maxlen=500)
        self._sse_listeners: list[Callable[[dict[str, Any]], None]] = []

    def _init_db(self) -> None:
        with self._db_lock:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS message_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    queue_name TEXT NOT NULL,
                    sender TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    created_at REAL NOT NULL,
                    delivered_at REAL
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS maintenance_tickets (
                    ticket_id TEXT PRIMARY KEY,
                    car_id TEXT NOT NULL,
                    issue TEXT NOT NULL,
                    priority TEXT NOT NULL,
                    mileage REAL NOT NULL,
                    assigned_station TEXT NOT NULL,
                    eta_minutes INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
            self._conn.commit()

    def close(self) -> None:
        with self._db_lock:
            self._conn.close()

    # ------------------------------------------------------------------
    # SSE event broadcasting (for real-time dashboard)
    # ------------------------------------------------------------------
    def register_listener(self, cb: Callable[[dict[str, Any]], None]) -> None:
        with self._lock:
            self._sse_listeners.append(cb)

    def unregister_listener(self, cb: Callable[[dict[str, Any]], None]) -> None:
        with self._lock:
            if cb in self._sse_listeners:
                self._sse_listeners.remove(cb)

    def emit_event(self, event_type: str, data: dict[str, Any]) -> None:
        event = {"type": event_type, "data": data, "ts": time.time()}
        with self._lock:
            listeners = list(self._sse_listeners)
        for cb in listeners:
            try:
                cb(event)
            except Exception:
                pass

    def add_log(self, category: str, message: str, details: dict[str, Any] | None = None) -> None:
        entry = {
            "category": category,
            "message": message,
            "details": details or {},
            "ts": time.time(),
        }
        with self._lock:
            self.event_log.appendleft(entry)
        self.emit_event("log", entry)

    # ------------------------------------------------------------------
    # Telemetry updates (UDP & Stream)
    # ------------------------------------------------------------------
    def record_telemetry(self, t: CarTelemetry, protocol: str) -> list[dict[str, Any]]:
        now = time.time()
        latency_ms = max(0.0, (now - t.timestamp) * 1000.0)
        d = t.to_dict()
        d["latency_ms"] = round(latency_ms, 2)
        d["received_at"] = now
        d["source"] = protocol

        with self._lock:
            self.cars[t.car_id] = d
            if t.car_id not in self.history:
                self.history[t.car_id] = deque(maxlen=self.history_limit)
            self.history[t.car_id].append(d)

            if protocol == "udp":
                self.metrics["udp_packets_received"] += 1
                self.metrics["udp_last_latency_ms"] = round(latency_ms, 2)
                last_seq = self._udp_last_seq.get(t.car_id)
                if last_seq is not None and t.seq > last_seq + 1:
                    self.metrics["udp_packets_dropped_est"] += t.seq - last_seq - 1
                if t.seq > 0:
                    self._udp_last_seq[t.car_id] = t.seq
            elif protocol == "stream":
                self.metrics["stream_frames_received"] += 1
                self.metrics["stream_last_latency_ms"] = round(latency_ms, 2)
                self._stream_frame_times.append(now)

        alerts = t.detect_alerts()
        self.emit_event("telemetry", d)
        return alerts

    def adjust_stream_connections(self, delta: int) -> None:
        with self._lock:
            self.metrics["stream_active_connections"] = max(
                0, self.metrics["stream_active_connections"] + delta
            )

    def get_stream_fps(self) -> float:
        now = time.time()
        cutoff = now - 5.0
        with self._lock:
            recent = [ts for ts in self._stream_frame_times if ts >= cutoff]
        return round(len(recent) / 5.0, 2)

    def get_speed_history(self, car_id: str) -> list[float]:
        with self._lock:
            hist = self.history.get(car_id)
            if not hist:
                return []
            return [float(item["speed"]) for item in hist]

    def get_fuel_history(self, car_id: str) -> list[float]:
        with self._lock:
            hist = self.history.get(car_id)
            if not hist:
                return []
            return [float(item["fuel_level"]) for item in hist]

    # ------------------------------------------------------------------
    # Maintenance tickets (TCP)
    # ------------------------------------------------------------------
    def create_maintenance_ticket(self, req: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            self.metrics["tcp_maintenance_requests"] += 1
            ticket_num = self.metrics["tcp_maintenance_requests"]
        created_at = time.time()
        ticket_id = f"MNT-{int(created_at) % 100000:05d}-{ticket_num:03d}"
        priority = str(req.get("priority", "NORMAL")).upper()
        eta_minutes = 15 if priority == "HIGH" else 45 if priority == "MEDIUM" else 90
        station = "Tram bao duong Trung tam #1" if priority == "HIGH" else "Tram dich vu #2"
        ticket = {
            "ticket_id": ticket_id,
            "car_id": str(req.get("car_id", "UNKNOWN")),
            "issue": str(req.get("issue", "Kiểm tra định kỳ")),
            "priority": priority,
            "mileage": float(req.get("mileage", 0.0)),
            "assigned_station": station,
            "eta_minutes": eta_minutes,
            "status": "CONFIRMED",
            "created_at": created_at,
        }
        with self._db_lock:
            self._conn.execute(
                """
                INSERT INTO maintenance_tickets
                (ticket_id, car_id, issue, priority, mileage, assigned_station, eta_minutes, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ticket["ticket_id"],
                    ticket["car_id"],
                    ticket["issue"],
                    ticket["priority"],
                    ticket["mileage"],
                    ticket["assigned_station"],
                    ticket["eta_minutes"],
                    ticket["status"],
                    ticket["created_at"],
                ),
            )
            self._conn.commit()
        with self._lock:
            self.maintenance_tickets.appendleft(ticket)
        self.add_log("TCP", f"Đã xác nhận yêu cầu bảo dưỡng {ticket_id} cho {ticket['car_id']}", ticket)
        self.emit_event("maintenance", ticket)
        return ticket

    # ------------------------------------------------------------------
    # Persistent message queue (SQLite)
    # ------------------------------------------------------------------
    def enqueue_message(self, queue_name: str, sender: str, payload: dict[str, Any]) -> dict[str, Any]:
        now = time.time()
        payload_json = json.dumps(payload, ensure_ascii=False)
        with self._db_lock:
            cur = self._conn.execute(
                """
                INSERT INTO message_queue (queue_name, sender, payload_json, status, created_at)
                VALUES (?, ?, ?, 'PENDING', ?)
                """,
                (queue_name, sender, payload_json, now),
            )
            self._conn.commit()
            msg_id = int(cur.lastrowid)
        with self._lock:
            self.metrics["queue_enqueued"] += 1
        return {
            "msg_id": msg_id,
            "queue": queue_name,
            "sender": sender,
            "payload": payload,
            "status": "PENDING",
            "created_at": now,
        }

    def get_pending_messages(self, queue_name: str) -> list[dict[str, Any]]:
        with self._db_lock:
            rows = self._conn.execute(
                """
                SELECT id, queue_name, sender, payload_json, status, created_at
                FROM message_queue
                WHERE queue_name = ? AND status = 'PENDING'
                ORDER BY id ASC
                """,
                (queue_name,),
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            result.append(
                {
                    "msg_id": int(row["id"]),
                    "queue": row["queue_name"],
                    "sender": row["sender"],
                    "payload": json.loads(row["payload_json"]),
                    "status": row["status"],
                    "created_at": float(row["created_at"]),
                }
            )
        return result

    def mark_message_delivered(self, msg_id: int) -> bool:
        now = time.time()
        with self._db_lock:
            cur = self._conn.execute(
                """
                UPDATE message_queue
                SET status = 'DELIVERED', delivered_at = ?
                WHERE id = ? AND status = 'PENDING'
                """,
                (now, msg_id),
            )
            self._conn.commit()
            updated = cur.rowcount > 0
        if updated:
            with self._lock:
                self.metrics["queue_delivered"] += 1
        return updated

    def count_pending_messages(self, queue_name: str | None = None) -> int:
        with self._db_lock:
            if queue_name:
                row = self._conn.execute(
                    "SELECT COUNT(*) AS cnt FROM message_queue WHERE queue_name = ? AND status = 'PENDING'",
                    (queue_name,),
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT COUNT(*) AS cnt FROM message_queue WHERE status = 'PENDING'"
                ).fetchone()
        return int(row["cnt"]) if row else 0

    def clear_queue(self, queue_name: str | None = None) -> None:
        with self._db_lock:
            if queue_name:
                self._conn.execute("DELETE FROM message_queue WHERE queue_name = ?", (queue_name,))
            else:
                self._conn.execute("DELETE FROM message_queue")
            self._conn.commit()

    # ------------------------------------------------------------------
    # RPC log
    # ------------------------------------------------------------------
    def record_rpc(self, method: str, params: dict[str, Any], result: Any, duration_ms: float) -> None:
        entry = {
            "method": method,
            "params": params,
            "result": result,
            "duration_ms": round(duration_ms, 3),
            "ts": time.time(),
        }
        with self._lock:
            self.metrics["rpc_calls"] += 1
            self.rpc_log.appendleft(entry)
        self.add_log("RPC", f"{method}() hoàn tất trong {entry['duration_ms']:.2f} ms", entry)
        self.emit_event("rpc", entry)

    def inc_metric(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self.metrics[name] = self.metrics.get(name, 0) + amount

    def get_snapshot(self, broker_status: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._lock:
            metrics = dict(self.metrics)
            metrics["stream_fps"] = self.get_stream_fps()
            metrics["queue_pending"] = self.count_pending_messages()
            return {
                "cars": dict(self.cars),
                "history": {k: list(v)[-40:] for k, v in self.history.items()},
                "maintenance_tickets": list(self.maintenance_tickets)[:20],
                "event_log": list(self.event_log)[:40],
                "rpc_log": list(self.rpc_log)[:20],
                "metrics": metrics,
                "broker": broker_status or {},
                "ts": time.time(),
            }

# ==========================================================================

# 2c. MESSAGE BROKER (DIRECT TẠM THỜI / PERSISTENT QUEUE / PUB-SUB)

# ==========================================================================

class _ClientConn:
    """Thread-safe wrapper around a connected TCP broker client."""

    def __init__(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        self.conn = conn
        self.addr = addr
        self.send_lock = threading.Lock()
        self.client_id: str | None = None
        self.subscriptions: set[str] = set()
        self.queues: set[str] = set()
        self.closed = False

    def send(self, payload: dict[str, Any]) -> bool:
        if self.closed:
            return False
        raw = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        try:
            with self.send_lock:
                self.conn.sendall(raw)
            return True
        except OSError:
            self.closed = True
            return False


class MessageBroker:
    """Central broker powering Direct (transient), Persistent Queue, and Pub/Sub."""

    def __init__(self, host: str, port: int, state: MonitoringState) -> None:
        self.host = host
        self.port = port
        self.state = state
        self._stop_event = threading.Event()
        self._server_sock: socket.socket | None = None
        self._thread: threading.Thread | None = None

        self._lock = threading.RLock()
        self._clients: set[_ClientConn] = set()
        self._direct_clients: dict[str, _ClientConn] = {}
        self._queue_consumers: dict[str, list[_ClientConn]] = {}
        self._in_flight: dict[int, _ClientConn] = {}

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen(64)
        sock.settimeout(0.5)
        self._server_sock = sock
        self._thread = threading.Thread(target=self._accept_loop, name="BrokerAccept", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._server_sock:
            try:
                self._server_sock.close()
            except OSError:
                pass
        with self._lock:
            clients = list(self._clients)
        for client in clients:
            try:
                client.conn.close()
            except OSError:
                pass
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def get_status(self) -> dict[str, Any]:
        with self._lock:
            subs = [
                {
                    "client_id": c.client_id or f"{c.addr[0]}:{c.addr[1]}",
                    "topics": sorted(c.subscriptions),
                }
                for c in self._clients
                if c.subscriptions
            ]
            return {
                "online_direct_receivers": sorted(self._direct_clients.keys()),
                "active_queue_consumers": {
                    q: [c.client_id or "anon" for c in conns]
                    for q, conns in self._queue_consumers.items()
                    if conns
                },
                "subscribers": subs,
                "pending_messages": self.state.count_pending_messages(),
            }

    # ------------------------------------------------------------------
    # Server-side programmatic publish (used by telemetry alert monitor)
    # ------------------------------------------------------------------
    def publish_internal(self, topic: str, payload: dict[str, Any], sender: str = "center") -> int:
        event = {
            "type": "PUBSUB_EVENT",
            "topic": topic,
            "sender": sender,
            "payload": payload,
            "ts": time.time(),
        }
        with self._lock:
            targets = [
                c
                for c in self._clients
                if any(topic_matches(pat, topic) for pat in c.subscriptions)
            ]
        delivered = 0
        for client in targets:
            if client.send(event):
                delivered += 1

        self.state.inc_metric("pubsub_published", 1)
        if delivered:
            self.state.inc_metric("pubsub_deliveries", delivered)
        self.state.add_log(
            "PUBSUB",
            f"Phát '{topic}' đến {delivered} subscriber",
            {"topic": topic, "sender": sender, "delivered": delivered, "payload": payload},
        )
        self.state.emit_event("pubsub", {"topic": topic, "sender": sender, "delivered": delivered, "payload": payload})
        return delivered

    # ------------------------------------------------------------------
    # Connection handling
    # ------------------------------------------------------------------
    def _accept_loop(self) -> None:
        assert self._server_sock is not None
        while not self._stop_event.is_set():
            try:
                conn, addr = self._server_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            client = _ClientConn(conn, addr)
            with self._lock:
                self._clients.add(client)
            t = threading.Thread(target=self._handle_client, args=(client,), daemon=True)
            t.start()

    def _handle_client(self, client: _ClientConn) -> None:
        buf = ""
        try:
            client.conn.settimeout(0.5)
            while not self._stop_event.is_set():
                try:
                    chunk = client.conn.recv(4096)
                except socket.timeout:
                    continue
                if not chunk:
                    break
                buf += chunk.decode("utf-8", errors="replace")
                while "\n" in buf:
                    line, buf = buf.split("\n", 1)
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        msg = json.loads(line)
                    except json.JSONDecodeError:
                        client.send({"type": "ERROR", "error": "Invalid JSON"})
                        continue
                    self._dispatch(client, msg)
        except OSError:
            pass
        finally:
            self._cleanup_client(client)

    def _cleanup_client(self, client: _ClientConn) -> None:
        client.closed = True
        try:
            client.conn.close()
        except OSError:
            pass
        with self._lock:
            self._clients.discard(client)
            if client.client_id and self._direct_clients.get(client.client_id) is client:
                del self._direct_clients[client.client_id]
                self.state.add_log("DIRECT", f"Bên nhận trực tiếp '{client.client_id}' đã ngắt kết nối")
            for qname in list(client.queues):
                conns = self._queue_consumers.get(qname)
                if conns and client in conns:
                    conns.remove(client)
                if conns is not None and not conns:
                    self._queue_consumers.pop(qname, None)
            # Release any unacked queue messages held by this disconnected consumer
            for mid, owner in list(self._in_flight.items()):
                if owner is client:
                    self._in_flight.pop(mid, None)

    def _dispatch(self, client: _ClientConn, msg: dict[str, Any]) -> None:
        action = str(msg.get("action", "")).upper()
        req_id = msg.get("req_id")

        if action == "PING":
            client.send({"type": "PONG", "req_id": req_id, "ts": time.time()})
            return

        if action == "REGISTER_DIRECT":
            cid = str(msg.get("client_id", "")).strip()
            if not cid:
                client.send({"type": "ERROR", "req_id": req_id, "error": "Missing client_id"})
                return
            client.client_id = cid
            with self._lock:
                self._direct_clients[cid] = client
            self.state.add_log("DIRECT", f"Bên nhận trực tiếp '{cid}' đã kết nối (online)")
            client.send({"type": "REGISTERED_DIRECT", "req_id": req_id, "client_id": cid})
            return

        if action == "DIRECT_SEND":
            sender = str(msg.get("from", client.client_id or "unknown"))
            target_id = str(msg.get("to", "")).strip()
            payload = msg.get("payload", {})
            self.state.inc_metric("direct_sent", 1)

            with self._lock:
                target = self._direct_clients.get(target_id)

            if target is not None and target.send(
                {
                    "type": "DIRECT_MESSAGE",
                    "from": sender,
                    "to": target_id,
                    "payload": payload,
                    "ts": time.time(),
                }
            ):
                self.state.inc_metric("direct_delivered", 1)
                self.state.add_log(
                    "DIRECT",
                    f"[Tạm thời] {sender} -> {target_id}: Đã chuyển ngay",
                    {"from": sender, "to": target_id, "status": "DELIVERED_TRANSIENT", "payload": payload},
                )
                client.send(
                    {
                        "type": "DIRECT_RESULT",
                        "req_id": req_id,
                        "status": "DELIVERED_TRANSIENT",
                        "to": target_id,
                    }
                )
            else:
                self.state.inc_metric("direct_dropped_offline", 1)
                self.state.add_log(
                    "DIRECT",
                    f"[Tạm thời] {sender} -> {target_id}: BỎ QUA vì bên nhận offline",
                    {"from": sender, "to": target_id, "status": "DROPPED_OFFLINE", "payload": payload},
                )
                client.send(
                    {
                        "type": "DIRECT_RESULT",
                        "req_id": req_id,
                        "status": "DROPPED_OFFLINE",
                        "to": target_id,
                        "reason": "Recipient is offline (transient messaging does not store messages).",
                    }
                )
            return

        if action == "QUEUE_ENQUEUE":
            queue_name = str(msg.get("queue", "")).strip()
            sender = str(msg.get("from", client.client_id or "unknown"))
            payload = msg.get("payload", {})
            if not queue_name:
                client.send({"type": "ERROR", "req_id": req_id, "error": "Missing queue name"})
                return
            record = self.state.enqueue_message(queue_name, sender, payload)
            delivered_now = self._try_deliver_pending(queue_name)
            status = "QUEUED_AND_PUSHED" if delivered_now > 0 else "QUEUED_OFFLINE"
            self.state.add_log(
                "QUEUE",
                f"[Bền vững] Lưu msg #{record['msg_id']} vào '{queue_name}' ({status})",
                {"msg_id": record["msg_id"], "queue": queue_name, "sender": sender, "status": status},
            )
            client.send(
                {
                    "type": "QUEUE_ENQUEUE_RESULT",
                    "req_id": req_id,
                    "status": status,
                    "msg_id": record["msg_id"],
                    "queue": queue_name,
                    "pending_count": self.state.count_pending_messages(queue_name),
                }
            )
            return

        if action == "QUEUE_SUBSCRIBE":
            queue_name = str(msg.get("queue", "")).strip()
            cid = str(msg.get("client_id", client.client_id or f"{client.addr[0]}:{client.addr[1]}"))
            client.client_id = cid
            if not queue_name:
                client.send({"type": "ERROR", "req_id": req_id, "error": "Missing queue name"})
                return
            client.queues.add(queue_name)
            with self._lock:
                conns = self._queue_consumers.setdefault(queue_name, [])
                if client not in conns:
                    conns.append(client)
            pending_before = self.state.count_pending_messages(queue_name)
            client.send(
                {
                    "type": "QUEUE_SUBSCRIBED",
                    "req_id": req_id,
                    "queue": queue_name,
                    "pending_count": pending_before,
                }
            )
            self.state.add_log(
                "QUEUE",
                f"Consumer '{cid}' đăng ký hàng đợi '{queue_name}' ({pending_before} tin đang chờ)",
            )
            self._try_deliver_pending(queue_name, target_client=client)
            return

        if action == "QUEUE_ACK":
            msg_id = int(msg.get("msg_id", -1))
            with self._lock:
                self._in_flight.pop(msg_id, None)
            ok = self.state.mark_message_delivered(msg_id)
            client.send(
                {
                    "type": "QUEUE_ACK_RESULT",
                    "req_id": req_id,
                    "msg_id": msg_id,
                    "acknowledged": ok,
                }
            )
            if ok:
                self.state.add_log("QUEUE", f"Consumer đã ACK msg #{msg_id} (DELIVERED)")
            return

        if action == "SUBSCRIBE":
            cid = str(msg.get("client_id", client.client_id or f"{client.addr[0]}:{client.addr[1]}"))
            topics = msg.get("topics", [])
            if isinstance(topics, str):
                topics = [topics]
            client.client_id = cid
            for topic in topics:
                client.subscriptions.add(str(topic))
            self.state.add_log("PUBSUB", f"Subscriber '{cid}' đăng ký: {sorted(client.subscriptions)}")
            client.send(
                {
                    "type": "SUBSCRIBED",
                    "req_id": req_id,
                    "client_id": cid,
                    "topics": sorted(client.subscriptions),
                }
            )
            return

        if action == "UNSUBSCRIBE":
            topics = msg.get("topics", [])
            if isinstance(topics, str):
                topics = [topics]
            for topic in topics:
                client.subscriptions.discard(str(topic))
            client.send(
                {
                    "type": "UNSUBSCRIBED",
                    "req_id": req_id,
                    "topics": sorted(client.subscriptions),
                }
            )
            return

        if action == "PUBLISH":
            topic = str(msg.get("topic", "")).strip()
            sender = str(msg.get("from", client.client_id or "unknown"))
            payload = msg.get("payload", {})
            if not topic:
                client.send({"type": "ERROR", "req_id": req_id, "error": "Missing topic"})
                return
            delivered = self.publish_internal(topic, payload, sender=sender)
            client.send(
                {
                    "type": "PUBLISH_RESULT",
                    "req_id": req_id,
                    "topic": topic,
                    "delivered_count": delivered,
                }
            )
            return

        if action == "STATUS":
            client.send({"type": "STATUS_RESULT", "req_id": req_id, "status": self.get_status()})
            return

        client.send({"type": "ERROR", "req_id": req_id, "error": f"Unknown action: {action}"})

    def _try_deliver_pending(self, queue_name: str, target_client: _ClientConn | None = None) -> int:
        with self._lock:
            consumers = [target_client] if target_client is not None else list(self._queue_consumers.get(queue_name, []))
            if not consumers:
                return 0
            pending = self.state.get_pending_messages(queue_name)
            to_send: list[tuple[dict[str, Any], _ClientConn]] = []
            for idx, item in enumerate(pending):
                mid = int(item["msg_id"])
                if mid in self._in_flight:
                    continue
                consumer = consumers[idx % len(consumers)]
                self._in_flight[mid] = consumer
                to_send.append((item, consumer))

        pushed = 0
        for item, consumer in to_send:
            mid = int(item["msg_id"])
            ok = consumer.send(
                {
                    "type": "QUEUE_MESSAGE",
                    "msg_id": mid,
                    "queue": item["queue"],
                    "from": item["sender"],
                    "payload": item["payload"],
                    "created_at": item["created_at"],
                }
            )
            if ok:
                pushed += 1
            else:
                with self._lock:
                    self._in_flight.pop(mid, None)
        return pushed

# ==========================================================================

# 2a. IPC SERVERS (TCP MAINTENANCE & UDP TELEMETRY)

# ==========================================================================

class TCPMaintenanceServer:
    """Handles maintenance requests from cars over TCP and returns ACK tickets."""

    def __init__(self, host: str, port: int, state: MonitoringState) -> None:
        self.host = host
        self.port = port
        self.state = state
        self._stop_event = threading.Event()
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen(32)
        sock.settimeout(0.5)
        self._sock = sock
        self._thread = threading.Thread(target=self._serve, name="TCPMaintenance", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def _serve(self) -> None:
        assert self._sock is not None
        while not self._stop_event.is_set():
            try:
                conn, addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            t = threading.Thread(target=self._handle_conn, args=(conn, addr), daemon=True)
            t.start()

    def _handle_conn(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        with conn:
            conn.settimeout(2.0)
            buf = ""
            while not self._stop_event.is_set():
                try:
                    data = conn.recv(4096)
                except socket.timeout:
                    continue
                except OSError:
                    break
                if not data:
                    break
                buf += data.decode("utf-8", errors="replace")
                while "\n" in buf:
                    line, buf = buf.split("\n", 1)
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        req = json.loads(line)
                    except json.JSONDecodeError:
                        err = {"status": "ERROR", "message": "Invalid JSON"}
                        conn.sendall((json.dumps(err) + "\n").encode("utf-8"))
                        continue
                    ticket = self.state.create_maintenance_ticket(req)
                    ack: dict[str, Any] = {
                        "status": "CONFIRMED",
                        "message": f"Đã tiếp nhận yêu cầu bảo dưỡng cho xe {ticket['car_id']}",
                        "ticket": ticket,
                        "server_ts": time.time(),
                    }
                    conn.sendall((json.dumps(ack, ensure_ascii=False) + "\n").encode("utf-8"))


class UDPTelemetryServer:
    """Receives sensor datagrams over UDP (fire-and-forget, low latency)."""

    def __init__(
        self,
        host: str,
        port: int,
        state: MonitoringState,
        on_alerts: Callable[[list[dict[str, Any]]], None] | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.state = state
        self.on_alerts = on_alerts
        self._stop_event = threading.Event()
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.settimeout(0.5)
        self._sock = sock
        self._thread = threading.Thread(target=self._serve, name="UDPTelemetry", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def _serve(self) -> None:
        assert self._sock is not None
        while not self._stop_event.is_set():
            try:
                raw, _addr = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                data = json.loads(raw.decode("utf-8"))
                telemetry = CarTelemetry.from_dict(data)
            except (UnicodeDecodeError, json.JSONDecodeError, KeyError, ValueError):
                continue
            alerts = self.state.record_telemetry(telemetry, protocol="udp")
            if alerts and self.on_alerts:
                self.on_alerts(alerts)

# ==========================================================================

# 2b. XML-RPC ANALYTICS SERVER

# ==========================================================================

class _QuietHandler(SimpleXMLRPCRequestHandler):
    rpc_paths = ("/RPC2",)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return


class _ThreadedXMLRPCServer(ThreadingMixIn, SimpleXMLRPCServer):
    daemon_threads = True
    allow_reuse_address = True


class CarAnalyticsRPCService:
    """Remote procedures exposed to car clients."""

    def __init__(self, state: MonitoringState) -> None:
        self.state = state

    def ping(self) -> dict[str, Any]:
        return {"status": "ok", "ts": time.time()}

    def calculate_avg_speed(self, car_id: str, speeds: list[float] | None = None) -> dict[str, Any]:
        t0 = time.perf_counter()
        if speeds:
            values = [float(x) for x in speeds]
            source = "client_samples"
        else:
            values = self.state.get_speed_history(car_id)
            source = "server_history"

        if not values:
            result = {
                "car_id": car_id,
                "avg_speed_kmh": 0.0,
                "min_speed_kmh": 0.0,
                "max_speed_kmh": 0.0,
                "sample_count": 0,
                "source": source,
            }
        else:
            result = {
                "car_id": car_id,
                "avg_speed_kmh": round(sum(values) / len(values), 2),
                "min_speed_kmh": round(min(values), 2),
                "max_speed_kmh": round(max(values), 2),
                "sample_count": len(values),
                "source": source,
            }
        dt_ms = (time.perf_counter() - t0) * 1000.0
        self.state.record_rpc("calculate_avg_speed", {"car_id": car_id, "source": source}, result, dt_ms)
        return result

    def calculate_fuel_consumption(
        self,
        car_id: str,
        distance_km: float,
        fuel_used_liters: float = -1.0,
        start_fuel_pct: float = -1.0,
        end_fuel_pct: float = -1.0,
        tank_capacity_liters: float = DEFAULT_TANK_CAPACITY_LITERS,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        dist = float(distance_km)
        if dist <= 0:
            raise ValueError("distance_km must be > 0")

        if fuel_used_liters >= 0:
            used_l = float(fuel_used_liters)
            mode = "explicit_liters"
        elif start_fuel_pct >= 0 and end_fuel_pct >= 0:
            delta_pct = max(0.0, float(start_fuel_pct) - float(end_fuel_pct))
            used_l = (delta_pct / 100.0) * float(tank_capacity_liters)
            mode = "explicit_percent_range"
        else:
            hist = self.state.get_fuel_history(car_id)
            if len(hist) >= 2 and hist[0] > hist[-1]:
                delta_pct = hist[0] - hist[-1]
                used_l = (delta_pct / 100.0) * float(tank_capacity_liters)
                mode = "server_history"
            else:
                used_l = (dist / 100.0) * DEFAULT_CONSUMPTION_L_PER_100KM
                mode = "estimated_default"

        l_per_100km = (used_l / dist) * 100.0 if dist > 0 else 0.0
        km_per_l = (dist / used_l) if used_l > 0 else 0.0
        result = {
            "car_id": car_id,
            "distance_km": round(dist, 2),
            "fuel_used_liters": round(used_l, 3),
            "consumption_l_per_100km": round(l_per_100km, 2),
            "efficiency_km_per_l": round(km_per_l, 2),
            "mode": mode,
        }
        dt_ms = (time.perf_counter() - t0) * 1000.0
        self.state.record_rpc(
            "calculate_fuel_consumption",
            {"car_id": car_id, "distance_km": dist, "mode": mode},
            result,
            dt_ms,
        )
        return result

    def estimate_travel_time(
        self,
        distance_km: float,
        car_id: str = "",
        avg_speed_kmh: float = -1.0,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        dist = float(distance_km)
        if dist < 0:
            raise ValueError("distance_km must be >= 0")

        if avg_speed_kmh > 0:
            speed = float(avg_speed_kmh)
            source = "provided_speed"
        else:
            hist = self.state.get_speed_history(car_id) if car_id else []
            if hist:
                speed = sum(hist) / len(hist)
                source = "server_history"
            else:
                speed = 60.0
                source = "default_speed"

        hours = dist / speed if speed > 0 else 0.0
        total_minutes = int(round(hours * 60.0))
        h, m = divmod(total_minutes, 60)
        result = {
            "car_id": car_id,
            "distance_km": round(dist, 2),
            "avg_speed_kmh": round(speed, 2),
            "estimated_hours": round(hours, 3),
            "estimated_minutes": round(hours * 60.0, 1),
            "formatted": f"{h} giờ {m} phút" if h > 0 else f"{m} phút",
            "source": source,
        }
        dt_ms = (time.perf_counter() - t0) * 1000.0
        self.state.record_rpc(
            "estimate_travel_time",
            {"distance_km": dist, "car_id": car_id, "avg_speed_kmh": speed},
            result,
            dt_ms,
        )
        return result

    def get_car_report(self, car_id: str, distance_km: float = 120.0) -> dict[str, Any]:
        avg_info = self.calculate_avg_speed(car_id)
        fuel_info = self.calculate_fuel_consumption(car_id, distance_km)
        eta_info = self.estimate_travel_time(distance_km, car_id, avg_info["avg_speed_kmh"] or -1.0)
        return {
            "car_id": car_id,
            "distance_km": distance_km,
            "avg_speed": avg_info,
            "fuel_consumption": fuel_info,
            "travel_time": eta_info,
        }


class RPCServer:
    """Lifecycle wrapper for the threaded XML-RPC server."""

    def __init__(self, host: str, port: int, state: MonitoringState) -> None:
        self.host = host
        self.port = port
        self.state = state
        self._server: _ThreadedXMLRPCServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._server = _ThreadedXMLRPCServer(
            (self.host, self.port),
            requestHandler=_QuietHandler,
            allow_none=True,
            logRequests=False,
        )
        self._server.register_introspection_functions()
        self._server.register_instance(CarAnalyticsRPCService(self.state))
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.25},
            name="XMLRPCServer",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()
            self._server.server_close()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)

# ==========================================================================

# 2d. STREAM TCP SERVER & REAL-TIME HTTP/SSE DASHBOARD

# ==========================================================================

class StreamTCPServer:
    """Receives continuous operational telemetry frames over long-lived TCP streams."""

    def __init__(
        self,
        host: str,
        port: int,
        state: MonitoringState,
        on_alerts: Callable[[list[dict[str, Any]]], None] | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.state = state
        self.on_alerts = on_alerts
        self._stop_event = threading.Event()
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen(32)
        sock.settimeout(0.5)
        self._sock = sock
        self._thread = threading.Thread(target=self._accept_loop, name="StreamTCP", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def _accept_loop(self) -> None:
        assert self._sock is not None
        while not self._stop_event.is_set():
            try:
                conn, addr = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            t = threading.Thread(target=self._handle_stream, args=(conn, addr), daemon=True)
            t.start()

    def _handle_stream(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        self.state.adjust_stream_connections(1)
        car_id: str | None = None
        buf = ""
        try:
            conn.settimeout(1.0)
            while not self._stop_event.is_set():
                try:
                    chunk = conn.recv(4096)
                except socket.timeout:
                    continue
                except OSError:
                    break
                if not chunk:
                    break
                buf += chunk.decode("utf-8", errors="replace")
                while "\n" in buf:
                    line, buf = buf.split("\n", 1)
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        data = json.loads(line)
                        telemetry = CarTelemetry.from_dict(data)
                    except (json.JSONDecodeError, KeyError, ValueError):
                        continue
                    if car_id is None:
                        car_id = telemetry.car_id
                        self.state.add_log("STREAM", f"Mở luồng dữ liệu liên tục từ {car_id} ({addr[0]}:{addr[1]})")
                    alerts = self.state.record_telemetry(telemetry, protocol="stream")
                    if alerts and self.on_alerts:
                        self.on_alerts(alerts)
        finally:
            self.state.adjust_stream_connections(-1)
            if car_id:
                self.state.add_log("STREAM", f"Đã đóng luồng dữ liệu từ {car_id}")
            try:
                conn.close()
            except OSError:
                pass


class DashboardHTTPServer:
    """Zero-dependency HTTP + Server-Sent Events (SSE) server for real-time monitoring."""

    def __init__(
        self,
        host: str,
        port: int,
        state: MonitoringState,
        broker: MessageBroker,
        web_dir: Path | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.state = state
        self.broker = broker
        self.web_dir = Path(web_dir) if web_dir else None
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def _send_json(self, code: int, payload: dict[str, Any]) -> None:
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:  # noqa: N802
                path = self.path.split("?", 1)[0]
                if path == "/" or path == "/index.html":
                    body = DASHBOARD_HTML.encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return

                if path == "/api/snapshot":
                    snap = outer.state.get_snapshot(outer.broker.get_status())
                    self._send_json(200, snap)
                    return

                if path == "/api/events":
                    self._serve_sse()
                    return

                self.send_error(404, "Not found")

            def _serve_sse(self) -> None:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()

                q: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=200)

                def on_event(ev: dict[str, Any]) -> None:
                    try:
                        q.put_nowait(ev)
                    except queue.Full:
                        pass

                outer.state.register_listener(on_event)
                try:
                    # Send initial snapshot immediately
                    init = outer.state.get_snapshot(outer.broker.get_status())
                    msg = f"event: snapshot\ndata: {json.dumps(init, ensure_ascii=False)}\n\n"
                    self.wfile.write(msg.encode("utf-8"))
                    self.wfile.flush()

                    last_heartbeat = time.time()
                    while True:
                        try:
                            ev = q.get(timeout=0.8)
                            line = f"event: {ev['type']}\ndata: {json.dumps(ev['data'], ensure_ascii=False)}\n\n"
                            self.wfile.write(line.encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            now = time.time()
                            if now - last_heartbeat >= 1.5:
                                snap = outer.state.get_snapshot(outer.broker.get_status())
                                hb = f"event: metrics\ndata: {json.dumps({'metrics': snap['metrics'], 'broker': snap['broker']}, ensure_ascii=False)}\n\n"
                                self.wfile.write(hb.encode("utf-8"))
                                self.wfile.flush()
                                last_heartbeat = now
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                    pass
                finally:
                    outer.state.unregister_listener(on_event)

        self._server = ThreadingHTTPServer((self.host, self.port), Handler)
        self._server.daemon_threads = True
        self._server.allow_reuse_address = True
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.25},
            name="DashboardHTTP",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()
            self._server.server_close()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)

# ==========================================================================

# TRUNG TÂM GIÁM SÁT HỢP NHẤT (SERVER ORCHESTRATOR)

# ==========================================================================

# Allow running directly as `python server/main.py`



class MonitoringCenterServer:
    """Starts and coordinates all 2a/2b/2c/2d communication services."""

    def __init__(
        self,
        host: str = HOST,
        tcp_port: int = TCP_MAINTENANCE_PORT,
        udp_port: int = UDP_TELEMETRY_PORT,
        rpc_port: int = RPC_PORT,
        broker_port: int = BROKER_PORT,
        stream_port: int = STREAM_TCP_PORT,
        dashboard_port: int = DASHBOARD_HTTP_PORT,
        db_path: Path = QUEUE_DB_PATH,
        enable_dashboard: bool = True,
        auto_publish_alerts: bool = True,
        alert_cooldown_sec: float = 5.0,
    ) -> None:
        self.host = host
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.rpc_port = rpc_port
        self.broker_port = broker_port
        self.stream_port = stream_port
        self.dashboard_port = dashboard_port
        self.auto_publish_alerts = auto_publish_alerts
        self.alert_cooldown_sec = alert_cooldown_sec
        self._last_alert_ts: dict[tuple[str, str], float] = {}
        self._alert_lock = threading.Lock()

        self.state = MonitoringState(db_path=db_path)
        self.broker = MessageBroker(host, broker_port, self.state)
        self.tcp_server = TCPMaintenanceServer(host, tcp_port, self.state)
        self.udp_server = UDPTelemetryServer(host, udp_port, self.state, on_alerts=self._handle_alerts)
        self.rpc_server = RPCServer(host, rpc_port, self.state)
        self.stream_server = StreamTCPServer(host, stream_port, self.state, on_alerts=self._handle_alerts)
        self.dashboard = (
            DashboardHTTPServer(host, dashboard_port, self.state, self.broker, None)
            if enable_dashboard
            else None
        )

    def _handle_alerts(self, alerts: list[dict[str, Any]]) -> None:
        if not self.auto_publish_alerts:
            return
        now = time.time()
        for alert in alerts:
            key = (str(alert.get("car_id")), str(alert.get("topic")))
            with self._alert_lock:
                prev = self._last_alert_ts.get(key, 0.0)
                if now - prev < self.alert_cooldown_sec:
                    continue
                self._last_alert_ts[key] = now
            self.broker.publish_internal(alert["topic"], alert, sender="monitoring-center")

    def start(self) -> None:
        self.broker.start()
        self.tcp_server.start()
        self.udp_server.start()
        self.rpc_server.start()
        self.stream_server.start()
        if self.dashboard:
            self.dashboard.start()
        self.state.add_log("SYSTEM", "Trung tâm giám sát đã khởi động tất cả dịch vụ")

    def stop(self) -> None:
        if self.dashboard:
            self.dashboard.stop()
        self.stream_server.stop()
        self.rpc_server.stop()
        self.udp_server.stop()
        self.tcp_server.stop()
        self.broker.stop()
        self.state.close()

    def print_banner(self) -> None:
        print("=" * 66)
        print("  TRUNG TAM GIAM SAT O TO (MONITORING CENTER SERVER)")
        print("=" * 66)
        print(f"  [2a] TCP Maintenance   : {self.host}:{self.tcp_port}")
        print(f"  [2a] UDP Telemetry     : {self.host}:{self.udp_port}")
        print(f"  [2b] XML-RPC Analytics : http://{self.host}:{self.rpc_port}/RPC2")
        print(f"  [2c] Message Broker    : {self.host}:{self.broker_port} (Direct / Queue / PubSub)")
        print(f"  [2d] Stream TCP        : {self.host}:{self.stream_port}")
        if self.dashboard:
            print(f"  [UI] Live Dashboard    : http://{self.host}:{self.dashboard_port}")
        print("=" * 66)

# ==========================================================================

# BROKER CLIENT (THREAD-SAFE REQUEST/RESPONSE + PUSH)

# ==========================================================================

class BrokerClient:
    """Connects to MessageBroker and cleanly separates RPC responses from push events."""

    def __init__(
        self,
        host: str,
        port: int,
        on_direct: Callable[[dict[str, Any]], None] | None = None,
        on_queue_msg: Callable[[dict[str, Any]], None] | None = None,
        on_pubsub: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.on_direct = on_direct
        self.on_queue_msg = on_queue_msg
        self.on_pubsub = on_pubsub

        self._sock: socket.socket | None = None
        self._send_lock = threading.Lock()
        self._pending_lock = threading.Lock()
        self._pending: dict[str, tuple[threading.Event, dict[str, Any]]] = {}
        self._stop_event = threading.Event()
        self._reader: threading.Thread | None = None

    def connect(self, timeout: float = 5.0) -> None:
        sock = socket.create_connection((self.host, self.port), timeout=timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(0.5)
        self._sock = sock
        self._stop_event.clear()
        self._reader = threading.Thread(target=self._read_loop, daemon=True)
        self._reader.start()

    def close(self) -> None:
        self._stop_event.set()
        if self._sock:
            try:
                self._sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        if self._reader and self._reader.is_alive():
            self._reader.join(timeout=2.0)

    def send_raw(self, payload: dict[str, Any]) -> None:
        if not self._sock:
            raise RuntimeError("BrokerClient is not connected")
        raw = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        with self._send_lock:
            self._sock.sendall(raw)

    def request(self, payload: dict[str, Any], timeout: float = 5.0) -> dict[str, Any]:
        req_id = uuid.uuid4().hex[:12]
        payload = dict(payload)
        payload["req_id"] = req_id
        ev = threading.Event()
        box: dict[str, Any] = {}
        with self._pending_lock:
            self._pending[req_id] = (ev, box)
        try:
            self.send_raw(payload)
            if not ev.wait(timeout=timeout):
                raise TimeoutError(f"Broker request timed out for action={payload.get('action')}")
            return box["response"]
        finally:
            with self._pending_lock:
                self._pending.pop(req_id, None)

    def register_direct(self, client_id: str) -> dict[str, Any]:
        return self.request({"action": "REGISTER_DIRECT", "client_id": client_id})

    def send_direct(self, sender: str, target_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        return self.request(
            {
                "action": "DIRECT_SEND",
                "from": sender,
                "to": target_id,
                "payload": payload,
            }
        )

    def enqueue_message(self, queue_name: str, sender: str, payload: dict[str, Any]) -> dict[str, Any]:
        return self.request(
            {
                "action": "QUEUE_ENQUEUE",
                "queue": queue_name,
                "from": sender,
                "payload": payload,
            }
        )

    def subscribe_queue(self, queue_name: str, client_id: str) -> dict[str, Any]:
        return self.request(
            {
                "action": "QUEUE_SUBSCRIBE",
                "queue": queue_name,
                "client_id": client_id,
            }
        )

    def ack_queue_message(self, msg_id: int) -> None:
        # Fire-and-forget safe from reader thread or worker thread
        self.send_raw({"action": "QUEUE_ACK", "msg_id": msg_id})

    def subscribe_topics(self, client_id: str, topics: list[str]) -> dict[str, Any]:
        return self.request(
            {
                "action": "SUBSCRIBE",
                "client_id": client_id,
                "topics": topics,
            }
        )

    def publish(self, topic: str, sender: str, payload: dict[str, Any]) -> dict[str, Any]:
        return self.request(
            {
                "action": "PUBLISH",
                "topic": topic,
                "from": sender,
                "payload": payload,
            }
        )

    def get_status(self) -> dict[str, Any]:
        return self.request({"action": "STATUS"})

    def _read_loop(self) -> None:
        assert self._sock is not None
        buf = ""
        while not self._stop_event.is_set():
            try:
                chunk = self._sock.recv(4096)
            except socket.timeout:
                continue
            except OSError:
                break
            if not chunk:
                break
            buf += chunk.decode("utf-8", errors="replace")
            while "\n" in buf:
                line, buf = buf.split("\n", 1)
                line = line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    continue
                req_id = msg.get("req_id")
                if req_id:
                    with self._pending_lock:
                        entry = self._pending.get(req_id)
                    if entry:
                        ev, box = entry
                        box["response"] = msg
                        ev.set()
                        continue
                mtype = msg.get("type")
                if mtype == "DIRECT_MESSAGE" and self.on_direct:
                    self.on_direct(msg)
                elif mtype == "QUEUE_MESSAGE" and self.on_queue_msg:
                    self.on_queue_msg(msg)
                elif mtype == "PUBSUB_EVENT" and self.on_pubsub:
                    self.on_pubsub(msg)

# ==========================================================================

# CAR CLIENT (GIẢ LẬP Ô TÔ)

# ==========================================================================

class CarClient:
    """Simulates a connected car communicating with the Monitoring Center."""

    def __init__(
        self,
        car_id: str,
        host: str = HOST,
        tcp_port: int = TCP_MAINTENANCE_PORT,
        udp_port: int = UDP_TELEMETRY_PORT,
        rpc_port: int = RPC_PORT,
        broker_port: int = BROKER_PORT,
        stream_port: int = STREAM_TCP_PORT,
    ) -> None:
        self.car_id = car_id
        self.host = host
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.rpc_port = rpc_port
        self.broker_port = broker_port
        self.stream_port = stream_port

        self._udp_seq = 0
        self._stream_seq = 0
        self._udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._stream_sock: socket.socket | None = None
        self._broker: BrokerClient | None = None

        # Simulated vehicle state
        self.speed = random.uniform(45.0, 85.0)
        self.engine_temp = random.uniform(82.0, 94.0)
        self.fuel_level = random.uniform(60.0, 95.0)
        self.tire_pressure = random.uniform(31.0, 34.0)

    def close(self) -> None:
        self.close_stream()
        if self._broker:
            self._broker.close()
            self._broker = None
        try:
            self._udp_sock.close()
        except OSError:
            pass

    def step_simulation(self, spike_alert: bool = False) -> CarTelemetry:
        """Advance vehicle telemetry realistically by one tick."""
        self.speed = max(0.0, min(145.0, self.speed + random.uniform(-6.0, 7.0)))
        self.engine_temp = max(70.0, min(118.0, self.engine_temp + random.uniform(-1.2, 1.8)))
        self.fuel_level = max(5.0, self.fuel_level - random.uniform(0.05, 0.25))
        self.tire_pressure = max(24.0, min(40.0, self.tire_pressure + random.uniform(-0.3, 0.3)))

        if spike_alert:
            # Deliberately create an overheat or low-fuel anomaly for demo visibility
            choice = random.choice(["overheat", "low_fuel", "tire", "overspeed"])
            if choice == "overheat":
                self.engine_temp = random.uniform(107.0, 114.0)
            elif choice == "low_fuel":
                self.fuel_level = random.uniform(8.0, 13.5)
            elif choice == "tire":
                self.tire_pressure = random.uniform(24.0, 26.8)
            else:
                self.speed = random.uniform(124.0, 138.0)

        return CarTelemetry(
            car_id=self.car_id,
            speed=round(self.speed, 1),
            engine_temp=round(self.engine_temp, 1),
            fuel_level=round(self.fuel_level, 1),
            tire_pressure=round(self.tire_pressure, 1),
            timestamp=time.time(),
        )

    # ------------------------------------------------------------------
    # 2a. TCP Maintenance Request / ACK
    # ------------------------------------------------------------------
    def send_maintenance_request(
        self,
        issue: str,
        priority: str = "MEDIUM",
        mileage: float = 25000.0,
        timeout: float = 5.0,
    ) -> dict[str, Any]:
        payload = {
            "car_id": self.car_id,
            "issue": issue,
            "priority": priority,
            "mileage": mileage,
            "timestamp": time.time(),
        }
        with socket.create_connection((self.host, self.tcp_port), timeout=timeout) as sock:
            sock.sendall((json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8"))
            sock.settimeout(timeout)
            buf = ""
            while "\n" not in buf:
                chunk = sock.recv(4096)
                if not chunk:
                    raise ConnectionError("Server closed TCP connection before sending ACK")
                buf += chunk.decode("utf-8", errors="replace")
            line = buf.split("\n", 1)[0]
            return json.loads(line)

    # ------------------------------------------------------------------
    # 2a. UDP Telemetry Datagram
    # ------------------------------------------------------------------
    def send_udp_telemetry(self, telemetry: CarTelemetry | None = None) -> CarTelemetry:
        t = telemetry or self.step_simulation()
        self._udp_seq += 1
        t.seq = self._udp_seq
        t.source = "udp"
        raw = json.dumps(t.to_dict(), ensure_ascii=False).encode("utf-8")
        self._udp_sock.sendto(raw, (self.host, self.udp_port))
        return t

    # ------------------------------------------------------------------
    # 2b. XML-RPC Client Calls
    # ------------------------------------------------------------------
    def _rpc(self) -> ServerProxy:
        return ServerProxy(f"http://{self.host}:{self.rpc_port}/RPC2", allow_none=True)

    def rpc_avg_speed(self, speeds: list[float] | None = None) -> dict[str, Any]:
        proxy = self._rpc()
        return proxy.calculate_avg_speed(self.car_id, speeds)  # type: ignore[return-value]

    def rpc_fuel_consumption(
        self,
        distance_km: float,
        fuel_used_liters: float = -1.0,
        start_fuel_pct: float = -1.0,
        end_fuel_pct: float = -1.0,
    ) -> dict[str, Any]:
        proxy = self._rpc()
        return proxy.calculate_fuel_consumption(  # type: ignore[return-value]
            self.car_id,
            distance_km,
            fuel_used_liters,
            start_fuel_pct,
            end_fuel_pct,
        )

    def rpc_travel_time(self, distance_km: float, avg_speed_kmh: float = -1.0) -> dict[str, Any]:
        proxy = self._rpc()
        return proxy.estimate_travel_time(distance_km, self.car_id, avg_speed_kmh)  # type: ignore[return-value]

    def rpc_full_report(self, distance_km: float = 120.0) -> dict[str, Any]:
        proxy = self._rpc()
        return proxy.get_car_report(self.car_id, distance_km)  # type: ignore[return-value]

    # ------------------------------------------------------------------
    # 2c. Message-Oriented Operations (Direct, Persistent Queue, Pub/Sub)
    # ------------------------------------------------------------------
    def _ensure_broker(self) -> BrokerClient:
        if self._broker is None:
            self._broker = BrokerClient(self.host, self.broker_port)
            self._broker.connect()
        return self._broker

    def send_direct_message(self, target_id: str, message: str, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = {"text": message, "car_id": self.car_id, "ts": time.time()}
        if extra:
            payload.update(extra)
        return self._ensure_broker().send_direct(self.car_id, target_id, payload)

    def send_queued_message(self, queue_name: str, message: str, extra: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = {"text": message, "car_id": self.car_id, "ts": time.time()}
        if extra:
            payload.update(extra)
        return self._ensure_broker().enqueue_message(queue_name, self.car_id, payload)

    def publish_alert(self, topic: str, message: str, severity: str = "WARNING", extra: dict[str, Any] | None = None) -> dict[str, Any]:
        payload = {
            "car_id": self.car_id,
            "topic": topic,
            "severity": severity,
            "message": message,
            "ts": time.time(),
        }
        if extra:
            payload.update(extra)
        return self._ensure_broker().publish(topic, self.car_id, payload)

    # ------------------------------------------------------------------
    # 2d. Stream-Oriented Operations (Continuous TCP Stream)
    # ------------------------------------------------------------------
    def open_stream(self, timeout: float = 5.0) -> None:
        self.close_stream()
        sock = socket.create_connection((self.host, self.stream_port), timeout=timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._stream_sock = sock

    def send_stream_frame(self, telemetry: CarTelemetry | None = None) -> CarTelemetry:
        if self._stream_sock is None:
            self.open_stream()
        assert self._stream_sock is not None
        t = telemetry or self.step_simulation()
        self._stream_seq += 1
        t.seq = self._stream_seq
        t.source = "stream"
        raw = (json.dumps(t.to_dict(), ensure_ascii=False) + "\n").encode("utf-8")
        self._stream_sock.sendall(raw)
        return t

    def close_stream(self) -> None:
        if self._stream_sock is not None:
            try:
                self._stream_sock.close()
            except OSError:
                pass
            self._stream_sock = None


def _run_continuous_car(car_id: str, host: str, interval: float, duration: float) -> None:
    car = CarClient(car_id=car_id, host=host)
    print(f"[{car_id}] Bat dau mo phong lien tuc (interval={interval}s)...")
    try:
        car.open_stream()
        start = time.time()
        tick = 0
        while duration <= 0 or (time.time() - start) < duration:
            tick += 1
            spike = (tick % 12 == 0)
            t = car.step_simulation(spike_alert=spike)
            car.send_stream_frame(t)
            if tick % 2 == 0:
                car.send_udp_telemetry(t)
            print(
                f"[{car_id}] #{tick:03d} | Toc do={t.speed:5.1f} km/h | "
                f"Nhiet={t.engine_temp:5.1f} C | Nhien lieu={t.fuel_level:4.1f}% | "
                f"Lop={t.tire_pressure:4.1f} PSI"
            )
            if tick == 4:
                ack = car.send_maintenance_request("Thay dau & kiem tra phanh", priority="MEDIUM", mileage=32400)
                print(f"[{car_id}] TCP ACK: {ack['ticket']['ticket_id']} ({ack['status']})")
            if tick == 6:
                rep = car.rpc_full_report(distance_km=150.0)
                print(
                    f"[{car_id}] RPC Report: avg={rep['avg_speed']['avg_speed_kmh']} km/h, "
                    f"fuel={rep['fuel_consumption']['consumption_l_per_100km']} L/100km, "
                    f"ETA={rep['travel_time']['formatted']}"
                )
            time.sleep(interval)
    except KeyboardInterrupt:
        print(f"\n[{car_id}] Dung mo phong.")
    finally:
        car.close()

# ==========================================================================

# PUB/SUB ALERT SUBSCRIBER

# ==========================================================================

class AlertSubscriber:
    """Subscribes to alert topics on the MessageBroker and records received events."""

    def __init__(
        self,
        subscriber_id: str,
        topics: list[str],
        host: str = HOST,
        broker_port: int = BROKER_PORT,
        verbose: bool = False,
    ) -> None:
        self.subscriber_id = subscriber_id
        self.topics = topics
        self.host = host
        self.broker_port = broker_port
        self.verbose = verbose
        self.received: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._client = BrokerClient(host, broker_port, on_pubsub=self._on_event)

    def _on_event(self, event: dict[str, Any]) -> None:
        with self._lock:
            self.received.append(event)
        if self.verbose:
            payload = event.get("payload", {})
            print(
                f"[SUB:{self.subscriber_id}] topic={event.get('topic')} "
                f"from={event.get('sender')} | {payload.get('message', payload)}"
            )

    def start(self) -> dict[str, Any]:
        self._client.connect()
        return self._client.subscribe_topics(self.subscriber_id, self.topics)

    def stop(self) -> None:
        self._client.close()

    def get_received(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.received)

# ==========================================================================

# DIRECT TRANSIENT RECEIVER & PERSISTENT QUEUE CONSUMER

# ==========================================================================

class MessageReceiver:
    """Connects as a direct transient recipient and/or persistent queue consumer."""

    def __init__(
        self,
        receiver_id: str,
        queue_name: str | None = None,
        host: str = HOST,
        broker_port: int = BROKER_PORT,
        auto_ack: bool = True,
        verbose: bool = False,
    ) -> None:
        self.receiver_id = receiver_id
        self.queue_name = queue_name or receiver_id
        self.host = host
        self.broker_port = broker_port
        self.auto_ack = auto_ack
        self.verbose = verbose

        self.direct_messages: list[dict[str, Any]] = []
        self.queue_messages: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._client = BrokerClient(
            host,
            broker_port,
            on_direct=self._on_direct,
            on_queue_msg=self._on_queue,
        )

    def _on_direct(self, msg: dict[str, Any]) -> None:
        with self._lock:
            self.direct_messages.append(msg)
        if self.verbose:
            payload = msg.get("payload", {})
            print(f"[RECV:{self.receiver_id}] DIRECT from={msg.get('from')} | {payload.get('text', payload)}")

    def _on_queue(self, msg: dict[str, Any]) -> None:
        with self._lock:
            self.queue_messages.append(msg)
        if self.verbose:
            payload = msg.get("payload", {})
            print(
                f"[RECV:{self.receiver_id}] QUEUE #{msg.get('msg_id')} "
                f"from={msg.get('from')} | {payload.get('text', payload)}"
            )
        if self.auto_ack and "msg_id" in msg:
            self._client.ack_queue_message(int(msg["msg_id"]))

    def start(self, enable_direct: bool = True, enable_queue: bool = True) -> None:
        self._client.connect()
        if enable_direct:
            self._client.register_direct(self.receiver_id)
        if enable_queue:
            self._client.subscribe_queue(self.queue_name, self.receiver_id)

    def stop(self) -> None:
        self._client.close()

    def get_direct_messages(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.direct_messages)

    def get_queue_messages(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self.queue_messages)

# ==========================================================================

# KỊCH BẢN DEMO BƯỚC 3 (1, 2, LIVE)

# ==========================================================================

def demo_scenario_1() -> None:
    print("\n" + "=" * 68)
    print("  KICH BAN 1: TAT CA CAC THANH PHAN CUNG HOAT DONG")
    print("=" * 68)
    center = MonitoringCenterServer(auto_publish_alerts=False)
    center.state.clear_queue()
    center.start()

    recv = MessageReceiver("dispatcher-1", queue_name="maintenance-q", verbose=True)
    sub_all = AlertSubscriber("DashboardAlert", ["alerts.*"], verbose=True)
    sub_maint = AlertSubscriber("MaintenanceTeam", ["alerts.overheat", "alerts.tire_pressure"], verbose=True)
    car1 = CarClient("CAR-01")
    car2 = CarClient("CAR-02")

    try:
        recv.start(enable_direct=True, enable_queue=True)
        sub_all.start()
        sub_maint.start()

        print("\n[2a] TCP: CAR-01 gui yeu cau bao duong...")
        ack = car1.send_maintenance_request("Thay dau & kiem tra he thong lam mat", priority="HIGH", mileage=50000)
        print(f" -> ACK: ticket={ack['ticket']['ticket_id']}, status={ack['status']}, station={ack['ticket']['assigned_station']}")

        print("\n[2a] UDP: CAR-01 gui 5 goi du lieu cam bien...")
        for _ in range(5):
            t = car1.send_udp_telemetry()
            print(f" -> UDP seq={t.seq} speed={t.speed}km/h temp={t.engine_temp}C fuel={t.fuel_level}%")
            time.sleep(0.05)

        print("\n[2b] RPC: CAR-01 goi ham tinh toan tu xa tren Server...")
        avg_res = car1.rpc_avg_speed()
        fuel_res = car1.rpc_fuel_consumption(distance_km=180.0, fuel_used_liters=13.5)
        eta_res = car1.rpc_travel_time(distance_km=180.0, avg_speed_kmh=avg_res["avg_speed_kmh"])
        print(f" -> Toc do TB : {avg_res['avg_speed_kmh']} km/h ({avg_res['sample_count']} mau tu server)")
        print(f" -> Tieu thu  : {fuel_res['consumption_l_per_100km']} L/100km ({fuel_res['efficiency_km_per_l']} km/L)")
        print(f" -> ETA 180km : {eta_res['formatted']} (@ {eta_res['avg_speed_kmh']} km/h)")

        print("\n[2c] Direct (tam thoi): dispatcher-1 dang ONLINE...")
        d_res = car1.send_direct_message("dispatcher-1", "Yeu cau dieu phoi xe cuu ho!")
        print(f" -> Ket qua: {d_res['status']}")

        print("\n[2c] Persistent Queue: Gui vao hang doi 'maintenance-q'...")
        q_res = car1.send_queued_message("maintenance-q", "Lich kiem tra lop xe CAR-01")
        print(f" -> Ket qua: {q_res['status']} (msg_id={q_res['msg_id']})")

        print("\n[2c] Pub/Sub: CAR-01 & CAR-02 phat canh bao...")
        car1.publish_alert("alerts.overheat", "Nhiet do dong co CAR-01 dat 110C!", severity="CRITICAL")
        car2.publish_alert("alerts.low_fuel", "Muc nhien lieu CAR-02 con 12%!", severity="WARNING")

        print("\n[2d] Stream TCP: CAR-02 truyen lien tuc 5 frame...")
        car2.open_stream()
        for _ in range(5):
            t = car2.send_stream_frame()
            print(f" -> STREAM seq={t.seq} speed={t.speed}km/h temp={t.engine_temp}C")
            time.sleep(0.15)

        time.sleep(0.3)
        print("\n[TONG KET KICH BAN 1]")
        print(f"  Metrics: {center.state.get_snapshot(center.broker.get_status())['metrics']}")
    finally:
        car1.close()
        car2.close()
        recv.stop()
        sub_all.stop()
        sub_maint.stop()
        center.stop()


def demo_scenario_2() -> None:
    print("\n" + "=" * 68)
    print("  KICH BAN 2: BEN NHAN NGUNG HOAT DONG VA KET NOI TRO LAI")
    print("=" * 68)
    center = MonitoringCenterServer(auto_publish_alerts=False)
    center.state.clear_queue()
    center.start()

    car = CarClient("CAR-01")
    sub_always = AlertSubscriber("AlwaysOnlineSub", ["alerts.*"], verbose=True)
    sub_flaky = AlertSubscriber("MobileAppSub", ["alerts.*"], verbose=True)
    recv = MessageReceiver("dispatcher-1", queue_name="maintenance-q", verbose=True)

    try:
        sub_always.start()
        sub_flaky.start()
        recv.start(enable_direct=True, enable_queue=True)

        print("\n>>> Buoc 1: Ngat ket noi dispatcher-1 va MobileAppSub (OFFLINE)")
        recv.stop()
        sub_flaky.stop()
        time.sleep(0.2)

        print("\n>>> Buoc 2: Gui Direct message khi ben nhan OFFLINE (se bi mat)")
        d_res = car.send_direct_message("dispatcher-1", "Tin nhan tam thoi luc offline")
        print(f" -> Ket qua Direct: {d_res['status']}")

        print("\n>>> Buoc 3: Gui 3 tin vao Persistent Queue khi ben nhan OFFLINE (duoc luu SQLite)")
        for i in range(1, 4):
            q_res = car.send_queued_message("maintenance-q", f"Thong bao ben vung #{i}")
            print(f" -> msg #{q_res['msg_id']}: {q_res['status']} (pending={q_res['pending_count']})")

        print("\n>>> Buoc 4: Phat canh bao Pub/Sub khi MobileAppSub OFFLINE")
        pub_res = car.publish_alert("alerts.overheat", "Qua nhiet khi MobileAppSub dang tat!", severity="CRITICAL")
        print(f" -> Da chuyen toi {pub_res['delivered_count']} subscriber dang online")
        time.sleep(0.2)

        print("\n>>> Buoc 5: Ket noi tro lai dispatcher-1 va MobileAppSub (RECONNECT)")
        recv2 = MessageReceiver("dispatcher-1", queue_name="maintenance-q", verbose=True)
        sub_flaky2 = AlertSubscriber("MobileAppSub", ["alerts.*"], verbose=True)
        try:
            recv2.start(enable_direct=True, enable_queue=True)
            sub_flaky2.start()
            time.sleep(0.4)

            print(f" -> Direct messages nhan duoc sau reconnect (tu luc offline): {len(recv2.get_direct_messages())}")
            print(f" -> Queue messages nhan duoc sau reconnect (tu SQLite FIFO): {len(recv2.get_queue_messages())}")
            print(f" -> Pub/Sub MobileAppSub nhan duoc tin cu (luc offline): {len(sub_flaky2.get_received())}")

            print("\n>>> Buoc 6: Gui tin moi sau khi ket noi lai")
            d2 = car.send_direct_message("dispatcher-1", "Tin truc tiep sau khi online lai")
            print(f" -> Direct sau reconnect: {d2['status']}")
            pub2 = car.publish_alert("alerts.low_fuel", "Canh bao moi sau reconnect", severity="WARNING")
            print(f" -> Pub/Sub sau reconnect da toi {pub2['delivered_count']} subscriber")
            time.sleep(0.3)
        finally:
            recv2.stop()
            sub_flaky2.stop()
    finally:
        car.close()
        sub_always.stop()
        center.stop()


def demo_live() -> None:
    center = MonitoringCenterServer(auto_publish_alerts=True, alert_cooldown_sec=4.0)
    center.start()
    center.print_banner()
    print("Dang chay mo phong live voi 2 xe (CAR-01, CAR-02), 2 subscriber & 1 dispatcher.")
    print(f"Mo trinh duyet tai: http://{HOST}:{DASHBOARD_HTTP_PORT}")
    print("Nhan Ctrl+C de dung...\n")

    recv = MessageReceiver("dispatcher-1", queue_name="maintenance-q", verbose=True)
    sub1 = AlertSubscriber("DashboardAlert", ["alerts.*"], verbose=True)
    sub2 = AlertSubscriber("MaintenanceTeam", ["alerts.overheat", "alerts.tire_pressure"], verbose=True)
    recv.start()
    sub1.start()
    sub2.start()

    stop = threading.Event()

    def run_car(car_id: str, interval: float) -> None:
        car = CarClient(car_id)
        try:
            car.open_stream()
            tick = 0
            while not stop.is_set():
                tick += 1
                t = car.step_simulation(spike_alert=(tick % 9 == 0))
                car.send_stream_frame(t)
                if tick % 2 == 0:
                    car.send_udp_telemetry(t)
                if tick % 10 == 3:
                    car.send_maintenance_request(f"Kiem tra dinh ky dot {tick}", priority="MEDIUM", mileage=20000 + tick * 150)
                if tick % 10 == 6:
                    car.rpc_full_report(distance_km=120.0)
                if tick % 10 == 8:
                    car.send_direct_message("dispatcher-1", f"Bao cao truc tiep tu {car_id} (#{tick})")
                stop.wait(interval)
        finally:
            car.close()

    threads = [
        threading.Thread(target=run_car, args=("CAR-01", 0.7), daemon=True),
        threading.Thread(target=run_car, args=("CAR-02", 0.9), daemon=True),
    ]
    for th in threads:
        th.start()

    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nDang dung demo live...")
    finally:
        stop.set()
        for th in threads:
            th.join(timeout=2.0)
        recv.stop()
        sub1.stop()
        sub2.stop()
        center.stop()
        print("Da dung.")

# ==========================================================================

# BỘ KIỂM THỬ TỰ ĐỘNG BƯỚC 3 (UNITTEST)

# ==========================================================================

def _wait_until(predicate, timeout: float = 3.0, step: float = 0.03) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(step)
    return False


class Step3ScenariosTest(unittest.TestCase):
    """Tests Scenario 1 (all online), Scenario 2 (offline -> reconnect), and broker restart durability."""

    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "queue.db"
        self.ports = {
            "tcp_port": 19001,
            "udp_port": 19002,
            "rpc_port": 19003,
            "broker_port": 19004,
            "stream_port": 19005,
            "dashboard_port": 18080,
        }
        self.server = MonitoringCenterServer(
            host="127.0.0.1",
            db_path=self.db_path,
            enable_dashboard=True,
            auto_publish_alerts=False,
            **self.ports,
        )
        self.server.start()

    def tearDown(self) -> None:
        self.server.stop()
        self._tmpdir.cleanup()

    def _make_car(self, car_id: str) -> CarClient:
        return CarClient(
            car_id=car_id,
            host="127.0.0.1",
            tcp_port=self.ports["tcp_port"],
            udp_port=self.ports["udp_port"],
            rpc_port=self.ports["rpc_port"],
            broker_port=self.ports["broker_port"],
            stream_port=self.ports["stream_port"],
        )

    def test_scenario_1_all_components_online(self) -> None:
        car1 = self._make_car("CAR-01")
        car2 = self._make_car("CAR-02")
        recv = MessageReceiver(
            "dispatcher-1",
            queue_name="maintenance-q",
            host="127.0.0.1",
            broker_port=self.ports["broker_port"],
        )
        sub_all = AlertSubscriber("sub-all", ["alerts.*"], host="127.0.0.1", broker_port=self.ports["broker_port"])
        sub_heat = AlertSubscriber("sub-heat", ["alerts.overheat"], host="127.0.0.1", broker_port=self.ports["broker_port"])
        sub_fuel = AlertSubscriber("sub-fuel", ["alerts.low_fuel"], host="127.0.0.1", broker_port=self.ports["broker_port"])

        try:
            recv.start(enable_direct=True, enable_queue=True)
            sub_all.start()
            sub_heat.start()
            sub_fuel.start()

            # 2a. TCP maintenance request -> ACK
            ack = car1.send_maintenance_request("Kiem tra phanh truoc", priority="HIGH", mileage=45120)
            self.assertEqual(ack["status"], "CONFIRMED")
            self.assertEqual(ack["ticket"]["car_id"], "CAR-01")
            self.assertTrue(ack["ticket"]["ticket_id"].startswith("MNT-"))

            # 2a. UDP telemetry ingestion
            for idx in range(5):
                t = CarTelemetry("CAR-01", 60.0 + idx * 5, 88.0 + idx, 70.0 - idx, 32.5, time.time())
                car1.send_udp_telemetry(t)
            self.assertTrue(_wait_until(lambda: self.server.state.metrics["udp_packets_received"] >= 5))

            # 2b. RPC calculations
            avg_res = car1.rpc_avg_speed()
            self.assertAlmostEqual(avg_res["avg_speed_kmh"], 70.0, places=1)
            self.assertEqual(avg_res["sample_count"], 5)

            fuel_res = car1.rpc_fuel_consumption(distance_km=200.0, fuel_used_liters=15.0)
            self.assertAlmostEqual(fuel_res["consumption_l_per_100km"], 7.5, places=2)
            self.assertAlmostEqual(fuel_res["efficiency_km_per_l"], 13.33, places=2)

            eta_res = car1.rpc_travel_time(distance_km=140.0, avg_speed_kmh=70.0)
            self.assertAlmostEqual(eta_res["estimated_hours"], 2.0, places=2)
            self.assertEqual(eta_res["formatted"], "2 giờ 0 phút")

            # 2c. Direct transient messaging (receiver online -> delivered immediately)
            direct_res = car1.send_direct_message("dispatcher-1", "Xe CAR-01 can ho tro truc tiep")
            self.assertEqual(direct_res["status"], "DELIVERED_TRANSIENT")
            self.assertTrue(_wait_until(lambda: len(recv.get_direct_messages()) == 1))

            # 2c. Persistent queue (receiver online -> pushed & ACKed)
            q_res = car1.send_queued_message("maintenance-q", "Lich bao duong thang 12")
            self.assertEqual(q_res["status"], "QUEUED_AND_PUSHED")
            self.assertTrue(_wait_until(lambda: len(recv.get_queue_messages()) == 1))
            self.assertTrue(_wait_until(lambda: self.server.state.count_pending_messages("maintenance-q") == 0))

            # 2c. Pub/Sub fan-out
            pub1 = car1.publish_alert("alerts.overheat", "Nhiet do 112C!", severity="CRITICAL")
            pub2 = car2.publish_alert("alerts.low_fuel", "Con 10% nhien lieu!", severity="WARNING")
            self.assertEqual(pub1["delivered_count"], 2)  # sub_all + sub_heat
            self.assertEqual(pub2["delivered_count"], 2)  # sub_all + sub_fuel
            self.assertTrue(_wait_until(lambda: len(sub_all.get_received()) == 2))
            self.assertTrue(_wait_until(lambda: len(sub_heat.get_received()) == 1))
            self.assertTrue(_wait_until(lambda: len(sub_fuel.get_received()) == 1))

            # 2d. Continuous Stream TCP
            car2.open_stream()
            for i in range(6):
                car2.send_stream_frame(
                    CarTelemetry("CAR-02", 80.0 + i, 90.0 + i * 0.5, 60.0 - i * 0.2, 33.0, time.time())
                )
            self.assertTrue(_wait_until(lambda: self.server.state.metrics["stream_frames_received"] >= 6))

            # Dashboard snapshot API check
            with urlopen(f"http://127.0.0.1:{self.ports['dashboard_port']}/api/snapshot", timeout=3.0) as resp:
                snap = json.loads(resp.read().decode("utf-8"))
            self.assertIn("CAR-01", snap["cars"])
            self.assertIn("CAR-02", snap["cars"])
            self.assertGreaterEqual(snap["metrics"]["tcp_maintenance_requests"], 1)
            self.assertGreaterEqual(snap["metrics"]["rpc_calls"], 3)
        finally:
            car1.close()
            car2.close()
            recv.stop()
            sub_all.stop()
            sub_heat.stop()
            sub_fuel.stop()

    def test_scenario_2_offline_and_reconnect(self) -> None:
        car = self._make_car("CAR-01")
        sub_online = AlertSubscriber("sub-online", ["alerts.*"], host="127.0.0.1", broker_port=self.ports["broker_port"])
        sub_offline = AlertSubscriber("sub-flaky", ["alerts.*"], host="127.0.0.1", broker_port=self.ports["broker_port"])
        recv = MessageReceiver("dispatcher-2", queue_name="offline-q", host="127.0.0.1", broker_port=self.ports["broker_port"])

        try:
            sub_online.start()
            sub_offline.start()
            recv.start(enable_direct=True, enable_queue=True)

            # Take receiver and one subscriber OFFLINE
            recv.stop()
            sub_offline.stop()
            self.assertTrue(
                _wait_until(lambda: "dispatcher-2" not in self.server.broker.get_status()["online_direct_receivers"])
            )

            # Direct transient message while offline -> DROPPED_OFFLINE
            d_res = car.send_direct_message("dispatcher-2", "Tin tam thoi luc offline")
            self.assertEqual(d_res["status"], "DROPPED_OFFLINE")

            # Persistent Queue messages while offline -> QUEUED_OFFLINE in SQLite
            sent_texts = ["Lenh 1: Kiem tra dau", "Lenh 2: Kiem tra loc gio", "Lenh 3: Kiem tra lop"]
            for txt in sent_texts:
                q_res = car.send_queued_message("offline-q", txt)
                self.assertEqual(q_res["status"], "QUEUED_OFFLINE")
            self.assertEqual(self.server.state.count_pending_messages("offline-q"), 3)

            # Pub/Sub alert while sub_offline is down -> only sub_online receives
            pub_offline = car.publish_alert("alerts.overheat", "Canh bao luc sub-flaky offline", severity="CRITICAL")
            self.assertEqual(pub_offline["delivered_count"], 1)
            self.assertTrue(_wait_until(lambda: len(sub_online.get_received()) == 1))

            # Reconnect receiver & flaky subscriber
            recv_reconnected = MessageReceiver(
                "dispatcher-2",
                queue_name="offline-q",
                host="127.0.0.1",
                broker_port=self.ports["broker_port"],
            )
            sub_reconnected = AlertSubscriber(
                "sub-flaky",
                ["alerts.*"],
                host="127.0.0.1",
                broker_port=self.ports["broker_port"],
            )
            try:
                recv_reconnected.start(enable_direct=True, enable_queue=True)
                sub_reconnected.start()

                # Persistent Queue delivers all 3 stored messages in FIFO order and ACKs them
                self.assertTrue(_wait_until(lambda: len(recv_reconnected.get_queue_messages()) == 3))
                got_texts = [m["payload"]["text"] for m in recv_reconnected.get_queue_messages()]
                self.assertEqual(got_texts, sent_texts)
                self.assertTrue(_wait_until(lambda: self.server.state.count_pending_messages("offline-q") == 0))

                # Transient direct message sent earlier is NOT recovered
                self.assertEqual(len(recv_reconnected.get_direct_messages()), 0)

                # New direct message after reconnect succeeds
                d_res2 = car.send_direct_message("dispatcher-2", "Tin truc tiep sau khi ket noi lai")
                self.assertEqual(d_res2["status"], "DELIVERED_TRANSIENT")
                self.assertTrue(_wait_until(lambda: len(recv_reconnected.get_direct_messages()) == 1))

                # Pub/Sub: reconnected subscriber missed old alert, receives only new one
                self.assertEqual(len(sub_reconnected.get_received()), 0)
                pub_after = car.publish_alert("alerts.low_fuel", "Canh bao sau khi reconnect", severity="WARNING")
                self.assertEqual(pub_after["delivered_count"], 2)
                self.assertTrue(_wait_until(lambda: len(sub_reconnected.get_received()) == 1))
                self.assertEqual(sub_reconnected.get_received()[0]["topic"], "alerts.low_fuel")
            finally:
                recv_reconnected.stop()
                sub_reconnected.stop()
        finally:
            car.close()
            sub_online.stop()

    def test_persistent_queue_survives_server_restart(self) -> None:
        car = self._make_car("CAR-03")
        try:
            res = car.send_queued_message("restart-q", "Thong diep truoc khi server khoi dong lai")
            self.assertEqual(res["status"], "QUEUED_OFFLINE")
        finally:
            car.close()

        # Restart server using the same SQLite DB
        self.server.stop()
        self.server = MonitoringCenterServer(
            host="127.0.0.1",
            db_path=self.db_path,
            enable_dashboard=False,
            auto_publish_alerts=False,
            **self.ports,
        )
        self.server.start()
        self.assertEqual(self.server.state.count_pending_messages("restart-q"), 1)

        recv = MessageReceiver("consumer-r", queue_name="restart-q", host="127.0.0.1", broker_port=self.ports["broker_port"])
        try:
            recv.start(enable_direct=False, enable_queue=True)
            self.assertTrue(_wait_until(lambda: len(recv.get_queue_messages()) == 1))
            self.assertEqual(
                recv.get_queue_messages()[0]["payload"]["text"],
                "Thong diep truoc khi server khoi dong lai",
            )
            self.assertTrue(_wait_until(lambda: self.server.state.count_pending_messages("restart-q") == 0))
        finally:
            recv.stop()

# ==========================================================================

# BENCHMARK HIỆU NĂNG CÁC CƠ CHẾ

# ==========================================================================

def _stats_ms(samples: list[float]) -> dict[str, float]:
    return {
        "avg_ms": round(statistics.mean(samples), 3),
        "p95_ms": round(sorted(samples)[min(len(samples) - 1, math.ceil(len(samples) * 0.95) - 1)], 3),
        "min_ms": round(min(samples), 3),
        "max_ms": round(max(samples), 3),
    }


def run_benchmark(iterations: int = 40) -> dict[str, dict[str, float]]:
    results: dict[str, dict[str, float]] = {}
    with tempfile.TemporaryDirectory() as tmpdir:
        server = MonitoringCenterServer(
            host="127.0.0.1",
            tcp_port=29001,
            udp_port=29002,
            rpc_port=29003,
            broker_port=29004,
            stream_port=29005,
            dashboard_port=28080,
            db_path=Path(tmpdir) / "bench.db",
            enable_dashboard=False,
            auto_publish_alerts=False,
        )
        server.start()
        car = CarClient(
            "CAR-BENCH",
            host="127.0.0.1",
            tcp_port=29001,
            udp_port=29002,
            rpc_port=29003,
            broker_port=29004,
            stream_port=29005,
        )
        recv = MessageReceiver("bench-recv", queue_name="bench-q", host="127.0.0.1", broker_port=29004)
        sub1 = AlertSubscriber("bench-s1", ["alerts.*"], host="127.0.0.1", broker_port=29004)
        sub2 = AlertSubscriber("bench-s2", ["alerts.*"], host="127.0.0.1", broker_port=29004)

        try:
            recv.start(enable_direct=True, enable_queue=True)
            sub1.start()
            sub2.start()

            # 1. TCP Maintenance (round-trip with new connection + ACK)
            tcp_lat = []
            for i in range(iterations):
                t0 = time.perf_counter()
                car.send_maintenance_request(f"Kiem tra #{i}", priority="MEDIUM", mileage=10000 + i)
                tcp_lat.append((time.perf_counter() - t0) * 1000.0)
            results["TCP Maintenance (RTT + ACK)"] = _stats_ms(tcp_lat)

            # 2. UDP Telemetry (client send time; connectionless fire-and-forget)
            udp_lat = []
            for i in range(iterations):
                t = CarTelemetry("CAR-BENCH", 75.0, 90.0, 60.0, 32.0, time.time())
                t0 = time.perf_counter()
                car.send_udp_telemetry(t)
                udp_lat.append((time.perf_counter() - t0) * 1000.0)
            results["UDP Sensor (send-only)"] = _stats_ms(udp_lat)

            # 3. XML-RPC call
            rpc_lat = []
            for i in range(iterations):
                t0 = time.perf_counter()
                car.rpc_travel_time(120.0, avg_speed_kmh=60.0 + (i % 20))
                rpc_lat.append((time.perf_counter() - t0) * 1000.0)
            results["XML-RPC (RTT)"] = _stats_ms(rpc_lat)

            # 4. Direct Transient Messaging (online)
            direct_lat = []
            for i in range(iterations):
                t0 = time.perf_counter()
                car.send_direct_message("bench-recv", f"ping {i}")
                direct_lat.append((time.perf_counter() - t0) * 1000.0)
            results["Direct Transient (online RTT)"] = _stats_ms(direct_lat)

            # 5. Persistent Queue (enqueue to SQLite + push)
            queue_lat = []
            for i in range(iterations):
                t0 = time.perf_counter()
                car.send_queued_message("bench-q", f"job {i}")
                queue_lat.append((time.perf_counter() - t0) * 1000.0)
            results["Persistent Queue (SQLite + push)"] = _stats_ms(queue_lat)

            # 6. Pub/Sub (2 subscribers)
            pubsub_lat = []
            for i in range(iterations):
                t0 = time.perf_counter()
                car.publish_alert("alerts.overheat", f"temp spike {i}", severity="WARNING")
                pubsub_lat.append((time.perf_counter() - t0) * 1000.0)
            results["Pub/Sub (2 subs RTT)"] = _stats_ms(pubsub_lat)

            # 7. Stream TCP (persistent socket frame write)
            car.open_stream()
            stream_lat = []
            for i in range(iterations):
                t = CarTelemetry("CAR-BENCH", 82.0, 91.0, 55.0, 32.5, time.time())
                t0 = time.perf_counter()
                car.send_stream_frame(t)
                stream_lat.append((time.perf_counter() - t0) * 1000.0)
            results["Stream TCP (persistent write)"] = _stats_ms(stream_lat)

            time.sleep(0.25)
            udp_received = server.state.metrics["udp_packets_received"]
            stream_received = server.state.metrics["stream_frames_received"]
            print(f"\nDelivery check: UDP received={udp_received}/{iterations}, Stream received={stream_received}/{iterations}")
            print(f"Direct received={len(recv.get_direct_messages())}/{iterations}, Queue received={len(recv.get_queue_messages())}/{iterations}")
            print(f"Pub/Sub sub1={len(sub1.get_received())}/{iterations}, sub2={len(sub2.get_received())}/{iterations}\n")
        finally:
            car.close()
            recv.stop()
            sub1.stop()
            sub2.stop()
            server.stop()

    print("| Cơ chế | Trung bình (ms) | P95 (ms) | Min (ms) | Max (ms) |")
    print("|---|---:|---:|---:|---:|")
    for name, st in results.items():
        print(f"| {name} | {st['avg_ms']:.3f} | {st['p95_ms']:.3f} | {st['min_ms']:.3f} | {st['max_ms']:.3f} |")

    out_path = DATA_DIR / "benchmark_results.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nSaved raw metrics to {out_path}")
    return results

# ==========================================================================
# CLI CHÍNH (GỘP 1 FILE DUY NHẤT)
# ==========================================================================

def run_server_cli(args: argparse.Namespace) -> None:
    center = MonitoringCenterServer(host=args.host, enable_dashboard=not args.no_dashboard)
    if args.clear_queue:
        center.state.clear_queue()
    if args.console_log:
        def _printer(ev: dict[str, Any]) -> None:
            if ev["type"] == "log":
                d = ev["data"]
                print(f"[{d['category']:6s}] {d['message']}")
        center.state.register_listener(_printer)

    center.start()
    center.print_banner()
    print("Nhan Ctrl+C de dung server...")

    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
    try:
        while not stop.is_set():
            time.sleep(0.3)
    finally:
        print("\nDang tat server...")
        center.stop()
        print("Da tat server.")


def run_car_cli(args: argparse.Namespace) -> None:
    if args.mode == "stream":
        _run_continuous_car(args.car_id, args.host, args.interval, args.duration)
        return
    car = CarClient(car_id=args.car_id, host=args.host)
    try:
        if args.mode == "tcp":
            res = car.send_maintenance_request(args.message, priority="HIGH", mileage=42000)
        elif args.mode == "udp":
            res = car.send_udp_telemetry().to_dict()
        elif args.mode == "rpc":
            avg_res = car.rpc_avg_speed()
            fuel_res = car.rpc_fuel_consumption(distance_km=args.distance, fuel_used_liters=args.fuel_used)
            eta_res = car.rpc_travel_time(distance_km=args.distance, avg_speed_kmh=avg_res["avg_speed_kmh"] or -1.0)
            res = {"avg_speed": avg_res, "fuel_consumption": fuel_res, "travel_time": eta_res}
        elif args.mode == "direct":
            res = car.send_direct_message(args.target, args.message)
        elif args.mode == "queue":
            res = car.send_queued_message(args.target, args.message)
        elif args.mode == "publish":
            res = car.publish_alert(args.topic, args.message, severity="CRITICAL")
        else:
            raise ValueError(args.mode)
        print(json.dumps(res, ensure_ascii=False, indent=2))
    finally:
        car.close()


def run_receiver_cli(args: argparse.Namespace) -> None:
    recv = MessageReceiver(args.receiver_id, queue_name=args.queue, host=args.host, verbose=True)
    recv.start(enable_direct=True, enable_queue=True)
    print(f"[RECV:{args.receiver_id}] Online (Direct + Queue '{args.queue}'). Nhan Ctrl+C de dung...")
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print(f"\n[RECV:{args.receiver_id}] Da ngat ket noi.")
    finally:
        recv.stop()


def run_subscriber_cli(args: argparse.Namespace) -> None:
    topics = [t.strip() for t in args.topics.split(",") if t.strip()]
    sub = AlertSubscriber(args.sub_id, topics, host=args.host, verbose=True)
    res = sub.start()
    print(f"[SUB:{args.sub_id}] Da dang ky topics: {res['topics']}. Nhan Ctrl+C de dung...")
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print(f"\n[SUB:{args.sub_id}] Dung subscriber.")
    finally:
        sub.stop()


def run_tests_cli() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(Step3ScenariosTest)
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    return 0 if result.wasSuccessful() else 1


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Hệ thống giám sát ô tô (phiên bản gộp 1 file duy nhất)."
    )
    sub = parser.add_subparsers(dest="command")

    p_demo = sub.add_parser("demo", help="Chạy kịch bản demo (1, 2, both, live)")
    p_demo.add_argument("--scenario", choices=["1", "2", "both", "live"], default="both")

    p_srv = sub.add_parser("server", help="Khởi động Trung tâm giám sát + Dashboard")
    p_srv.add_argument("--host", default=HOST)
    p_srv.add_argument("--no-dashboard", action="store_true")
    p_srv.add_argument("--console-log", action="store_true")
    p_srv.add_argument("--clear-queue", action="store_true")

    p_car = sub.add_parser("car", help="Giả lập ô tô (Client)")
    p_car.add_argument("--car-id", default="CAR-01")
    p_car.add_argument("--host", default=HOST)
    p_car.add_argument("--interval", type=float, default=0.8)
    p_car.add_argument("--duration", type=float, default=0.0)
    p_car.add_argument("--mode", choices=["stream", "tcp", "udp", "rpc", "direct", "queue", "publish"], default="stream")
    p_car.add_argument("--target", default="dispatcher-1")
    p_car.add_argument("--topic", default="alerts.overheat")
    p_car.add_argument("--message", default="Canh bao kiem tra tu xe")
    p_car.add_argument("--distance", type=float, default=120.0)
    p_car.add_argument("--fuel-used", type=float, default=-1.0)

    p_recv = sub.add_parser("receiver", help="Bộ nhận Direct (tạm thời) + Queue consumer (bền vững)")
    p_recv.add_argument("--id", default="dispatcher-1", dest="receiver_id")
    p_recv.add_argument("--queue", default="maintenance-q")
    p_recv.add_argument("--host", default=HOST)

    p_sub = sub.add_parser("subscriber", help="Subscriber nhận cảnh báo Pub/Sub")
    p_sub.add_argument("--id", default="DashboardAlert", dest="sub_id")
    p_sub.add_argument("--topics", default="alerts.*")
    p_sub.add_argument("--host", default=HOST)

    sub.add_parser("test", help="Chạy kiểm thử tự động Bước 3")
    p_bench = sub.add_parser("bench", help="Chạy benchmark đo độ trễ các cơ chế")
    p_bench.add_argument("--iterations", type=int, default=40)

    args = parser.parse_args()
    cmd = args.command or "demo"

    if cmd == "demo":
        sc = getattr(args, "scenario", "both")
        if sc == "1":
            demo_scenario_1()
        elif sc == "2":
            demo_scenario_2()
        elif sc == "both":
            demo_scenario_1()
            demo_scenario_2()
        else:
            demo_live()
    elif cmd == "server":
        run_server_cli(args)
    elif cmd == "car":
        run_car_cli(args)
    elif cmd == "receiver":
        run_receiver_cli(args)
    elif cmd == "subscriber":
        run_subscriber_cli(args)
    elif cmd == "test":
        sys.exit(run_tests_cli())
    elif cmd == "bench":
        run_benchmark(iterations=args.iterations)


if __name__ == "__main__":
    main()

