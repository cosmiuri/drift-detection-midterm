from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from math import sqrt
from typing import Dict, Tuple, Optional

import clickhouse_connect
import psycopg
from confluent_kafka import Consumer, KafkaError
from dateutil.parser import isoparse
from fastapi import FastAPI

# ============================================================
# CONFIG (MVP - hardcoded, easy to demo)
# ============================================================
KAFKA_BOOTSTRAP = "127.0.0.1:9092"
KAFKA_TOPIC = "telemetry.events"
KAFKA_GROUP = "drift-detector"

POSTGRES_DSN = "postgresql://drift:drift@localhost:5432/drift"

CLICKHOUSE_HOST = "127.0.0.1"
CLICKHOUSE_PORT = 8123
CLICKHOUSE_DB = "telemetry"
CLICKHOUSE_USER = "default"
CLICKHOUSE_PASSWORD = "123" # usually empty local

# ============================================================
# DRIFT LOGIC (EWMA baseline vs EWMA live)
# ============================================================

@dataclass
class DriftConfig:
    alpha_fast: float = 0.30
    alpha_slow: float = 0.01
    z_threshold: float = 2.0
    sustain_points: int = 6
    clear_points: int = 6
    var_floor: float = 1e-6


@dataclass
class DriftState:
    mu_slow: float
    var_slow: float
    mu_fast: float
    var_fast: float

    status: str = "NORMAL"  # NORMAL | DRIFTING
    drift_start_time: Optional[datetime] = None
    sustain_counter: int = 0
    clear_counter: int = 0
    last_event_time: Optional[datetime] = None


def ewma_update(mu: float, var: float, x: float, alpha: float) -> Tuple[float, float]:
    mu_new = (1.0 - alpha) * mu + alpha * x
    resid = x - mu_new
    var_new = (1.0 - alpha) * var + alpha * (resid * resid)
    return mu_new, var_new


def update_and_score(state: DriftState, x: float, cfg: DriftConfig) -> Tuple[DriftState, float]:
    mu_slow, var_slow = ewma_update(state.mu_slow, state.var_slow, x, cfg.alpha_slow)
    mu_fast, var_fast = ewma_update(state.mu_fast, state.var_fast, x, cfg.alpha_fast)

    denom = sqrt(max(var_slow, cfg.var_floor))
    z = abs(mu_fast - mu_slow) / denom

    state.mu_slow, state.var_slow = mu_slow, var_slow
    state.mu_fast, state.var_fast = mu_fast, var_fast
    return state, z


def advance_state_machine(state: DriftState, z: float, cfg: DriftConfig, t: datetime) -> Tuple[DriftState, Optional[str]]:
    """
    Returns event_type: 'START' or 'END' or None
    """
    if state.status == "NORMAL":
        state.sustain_counter = state.sustain_counter + 1 if z > cfg.z_threshold else 0
        if state.sustain_counter >= cfg.sustain_points:
            state.status = "DRIFTING"
            state.drift_start_time = t
            state.clear_counter = 0
            state.sustain_counter = 0
            return state, "START"
        return state, None

    # DRIFTING
    state.clear_counter = state.clear_counter + 1 if z <= cfg.z_threshold else 0
    if state.clear_counter >= cfg.clear_points:
        state.status = "NORMAL"
        state.drift_start_time = None
        state.clear_counter = 0
        state.sustain_counter = 0
        return state, "END"

    return state, None


# ============================================================
# APP + IN-MEMORY STATE
# ============================================================

app = FastAPI(title="Real-time Data Drift Detector")

Key = Tuple[str, str]  # (source_id, metric)

STATE: Dict[Key, DriftState] = {}
CFG: Dict[Key, DriftConfig] = {}   # optional per-key overrides from Postgres
LOCK = threading.Lock()


def make_drift_id(source_id: str, metric: str, start_time_iso: str) -> str:
    raw = f"{source_id}|{metric}|{start_time_iso}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


# ============================================================
# POSTGRES (load config/state, persist, idempotency)
# ============================================================

def load_pg_config_and_state():
    with psycopg.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            # per-key overrides (optional; empty is fine)
            cur.execute("""
                select source_id, metric, alpha_fast, alpha_slow, z_threshold, sustain_points, clear_points, var_floor
                from drift_config
            """)
            for r in cur.fetchall():
                CFG[(r[0], r[1])] = DriftConfig(
                    alpha_fast=float(r[2]),
                    alpha_slow=float(r[3]),
                    z_threshold=float(r[4]),
                    sustain_points=int(r[5]),
                    clear_points=int(r[6]),
                    var_floor=float(r[7]),
                )

            # restore state (restart safety)
            cur.execute("""
                select source_id, metric, mu_slow, var_slow, mu_fast, var_fast,
                       status, drift_start_time, sustain_counter, clear_counter, last_event_time
                from drift_state
            """)
            for r in cur.fetchall():
                STATE[(r[0], r[1])] = DriftState(
                    mu_slow=float(r[2]),
                    var_slow=float(r[3]),
                    mu_fast=float(r[4]),
                    var_fast=float(r[5]),
                    status=r[6],
                    drift_start_time=r[7],
                    sustain_counter=int(r[8]),
                    clear_counter=int(r[9]),
                    last_event_time=r[10],
                )


def get_cfg(k: Key) -> DriftConfig:
    return CFG.get(k, DriftConfig())


def ensure_state(k: Key, x: float) -> DriftState:
    if k not in STATE:
        # initialize baseline from first observation
        STATE[k] = DriftState(mu_slow=x, var_slow=1.0, mu_fast=x, var_fast=1.0)
    return STATE[k]


def persist_state_pg(k: Key, s: DriftState):
    with psycopg.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                insert into drift_state
                (source_id, metric, mu_slow, var_slow, mu_fast, var_fast,
                 status, drift_start_time, sustain_counter, clear_counter,
                 last_event_time, updated_at)
                values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, now())
                on conflict (source_id, metric) do update set
                  mu_slow=excluded.mu_slow,
                  var_slow=excluded.var_slow,
                  mu_fast=excluded.mu_fast,
                  var_fast=excluded.var_fast,
                  status=excluded.status,
                  drift_start_time=excluded.drift_start_time,
                  sustain_counter=excluded.sustain_counter,
                  clear_counter=excluded.clear_counter,
                  last_event_time=excluded.last_event_time,
                  updated_at=now()
                """,
                (
                    k[0], k[1],
                    s.mu_slow, s.var_slow, s.mu_fast, s.var_fast,
                    s.status, s.drift_start_time,
                    s.sustain_counter, s.clear_counter,
                    s.last_event_time
                )
            )
        conn.commit()


def register_drift_start_once(source_id: str, metric: str, start_time_iso: str) -> Optional[str]:
    """
    Guarantees no duplicate START events across restarts:
    inserts drift_id into Postgres unique table.
    Returns drift_id if inserted, else None.
    """
    did = make_drift_id(source_id, metric, start_time_iso)
    with psycopg.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            try:
                cur.execute(
                    "insert into drift_event_registry (drift_id, source_id, metric, start_time) values (%s,%s,%s,%s)",
                    (did, source_id, metric, start_time_iso)
                )
                conn.commit()
                return did
            except Exception:
                conn.rollback()
                return None


# ============================================================
# CLICKHOUSE (auto-create DB + tables; write raw + drift events)
# ============================================================
print("CLICKHOUSE AUTH DEBUG:", CLICKHOUSE_HOST, CLICKHOUSE_PORT, CLICKHOUSE_USER, repr(CLICKHOUSE_PASSWORD))
def ch_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,  # ✅ correct
        password=CLICKHOUSE_PASSWORD,  # ✅ correct
        database=CLICKHOUSE_DB,
    )


def ensure_clickhouse_schema(ch):
    # create db
    ch.command(f"create database if not exists {CLICKHOUSE_DB}")

    # raw_events
    ch.command(f"""
    create table if not exists {CLICKHOUSE_DB}.raw_events (
      ingested_at DateTime64(3) default now64(3),
      source_id String,
      metric LowCardinality(String),
      value Float64,
      event_time DateTime64(3),
      kafka_partition UInt16,
      kafka_offset UInt64
    )
    engine = MergeTree
    partition by toDate(event_time)
    order by (source_id, metric, event_time, kafka_partition, kafka_offset)
    """)

    # drift_events
    ch.command(f"""
    create table if not exists {CLICKHOUSE_DB}.drift_events (
      ingested_at DateTime64(3) default now64(3),
      drift_id String,
      source_id String,
      metric LowCardinality(String),
      event_type LowCardinality(String), -- START | END
      drift_time DateTime64(3),
      z_score Float64,
      mu_fast Float64,
      mu_slow Float64,
      var_slow Float64
    )
    engine = MergeTree
    partition by toDate(drift_time)
    order by (source_id, metric, drift_time, drift_id, event_type)
    """)


def write_raw_event(ch, payload: dict, partition: int, offset: int):
    ch.insert(
        "raw_events",
        [[
            payload["source_id"],
            payload["metric"],
            float(payload["value"]),
            payload["event_time"],
            int(partition),
            int(offset),
        ]],
        column_names=["source_id", "metric", "value", "event_time", "kafka_partition", "kafka_offset"],
    )


def write_drift_event(ch, did: str, source_id: str, metric: str, event_type: str,
                     t_iso: str, z: float, s: DriftState):
    ch.insert(
        "drift_events",
        [[
            did,
            source_id,
            metric,
            event_type,
            t_iso,
            float(z),
            float(s.mu_fast),
            float(s.mu_slow),
            float(s.var_slow),
        ]],
        column_names=["drift_id", "source_id", "metric", "event_type", "drift_time",
                      "z_score", "mu_fast", "mu_slow", "var_slow"],
    )


# ============================================================
# KAFKA CONSUMER LOOP (background thread)
# ============================================================

def consumer_loop():
    # Load state/config from Postgres for restart safety
    load_pg_config_and_state()

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": KAFKA_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([KAFKA_TOPIC])

    ch = ch_client()
    ensure_clickhouse_schema(ch)

    print("Consumer started. Listening Kafka:", KAFKA_BOOTSTRAP, "topic:", KAFKA_TOPIC)

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue

        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print("Kafka error:", msg.error())
            continue

        try:
            payload = json.loads(msg.value().decode("utf-8"))

            source_id = payload["source_id"]
            metric = payload["metric"]
            x = float(payload["value"])

            t = isoparse(payload["event_time"])
            if t.tzinfo is None:
                t = t.replace(tzinfo=timezone.utc)
            t_iso = t.isoformat()

            k = (source_id, metric)

            with LOCK:
                s = ensure_state(k, x)
                cfg = get_cfg(k)

                s, z = update_and_score(s, x, cfg)
                s.last_event_time = t

                s, ev = advance_state_machine(s, z, cfg, t)

                # Persist rolling state to Postgres
                persist_state_pg(k, s)

                # Write raw event to ClickHouse
                write_raw_event(ch, payload, msg.partition(), msg.offset())

                # Drift events
                if ev == "START":
                    did = register_drift_start_once(source_id, metric, t_iso)
                    if did:  # only once
                        write_drift_event(ch, did, source_id, metric, "START", t_iso, z, s)

                elif ev == "END":
                    # END is not idempotent here; fine for MVP.
                    # If you want strict idempotency, store current drift_id in drift_state too.
                    did = make_drift_id(source_id, metric, t_iso)
                    write_drift_event(ch, did, source_id, metric, "END", t_iso, z, s)

        except Exception as e:
            print("Processing error:", e)


# ============================================================
# FASTAPI ROUTES
# ============================================================

@app.on_event("startup")
def on_startup():
    t = threading.Thread(target=consumer_loop, daemon=True)
    t.start()


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/drifts")
def drifts():
    with LOCK:
        out = []
        for (source_id, metric), s in STATE.items():
            if s.status == "DRIFTING":
                out.append({
                    "source_id": source_id,
                    "metric": metric,
                    "since": s.drift_start_time,
                    "last_event_time": s.last_event_time,
                    "mu_fast": s.mu_fast,
                    "mu_slow": s.mu_slow,
                })
        return {"count": len(out), "drifts": out}


@app.get("/status/{source_id}/{metric}")
def status_one(source_id: str, metric: str):
    k = (source_id, metric)
    with LOCK:
        s = STATE.get(k)
        if not s:
            return {"exists": False}
        return {
            "exists": True,
            "source_id": source_id,
            "metric": metric,
            "status": s.status,
            "since": s.drift_start_time,
            "last_event_time": s.last_event_time,
            "mu_fast": s.mu_fast,
            "mu_slow": s.mu_slow,
            "var_slow": s.var_slow,
        }