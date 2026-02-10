import json
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

BOOTSTRAP = "127.0.0.1:9092"
TOPIC = "telemetry.events"

METRICS = ["cpu_usage", "memory_usage", "request_latency"]

p = Producer({"bootstrap.servers": BOOTSTRAP})


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def send_event(source_id: str, metric: str, value: float) -> None:
    msg = {
        "source_id": source_id,
        "metric": metric,
        "value": float(value),
        "event_time": now_iso(),
    }
    p.produce(TOPIC, json.dumps(msg).encode("utf-8"))
    p.poll(0)


def gaussian_clip(mu: float, sigma: float, lo: float, hi: float) -> float:
    x = random.gauss(mu, sigma)
    return max(lo, min(hi, x))


def run():
    sources = [f"dev-{i:04d}" for i in range(1, 51)]  # 50 producers/sources

    # Phase settings
    normal_secs = 10
    drift_secs = 12
    recover_secs = 10

    # Pick some drifting sources
    drifting_sources = set(random.sample(sources, 8))

    start = time.time()

    def phase_elapsed() -> float:
        return time.time() - start

    print("Starting producer simulation...")
    print("Drifting sources:", sorted(drifting_sources)[:10], "..." if len(drifting_sources) > 10 else "")

    while True:
        t = phase_elapsed()

        if t < normal_secs:
            phase = "NORMAL"
        elif t < normal_secs + drift_secs:
            phase = "DRIFT"
        elif t < normal_secs + drift_secs + recover_secs:
            phase = "RECOVER"
        else:
            break

        for source_id in sources:
            # different rates per source: some send more frequently
            if random.random() > 0.15:
                continue

            # Guarantee sustained drift per (source_id, metric)
            if phase == "DRIFT" and source_id in drifting_sources:
                metric = "cpu_usage"
            else:
                metric = random.choice(METRICS)

            if metric == "cpu_usage":
                base_mu, base_sigma = 0.40, 0.04
                drift_mu = 0.85
                lo, hi = 0.0, 1.0
            elif metric == "memory_usage":
                base_mu, base_sigma = 0.55, 0.05
                drift_mu = 0.90
                lo, hi = 0.0, 1.0
            else:  # request_latency (ms)
                base_mu, base_sigma = 120.0, 15.0
                drift_mu = 260.0
                lo, hi = 1.0, 2000.0

            mu = base_mu
            if phase == "DRIFT" and source_id in drifting_sources:
                mu = drift_mu
            elif phase == "RECOVER":
                mu = base_mu

            value = gaussian_clip(mu, base_sigma, lo, hi)

            # Occasionally create duplicates (to simulate retries)
            send_event(source_id, metric, value)
            if random.random() < 0.02:
                send_event(source_id, metric, value)

        time.sleep(0.05)

    p.flush()
    print("Done. Sent events for phases: NORMAL -> DRIFT -> RECOVER")


if __name__ == "__main__":
    run()