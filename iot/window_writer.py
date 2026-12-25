"""Часть 2. iot-windows -> ClickHouse iot_windows, метрики на :9104."""
import json
from datetime import datetime

import clickhouse_connect
from prometheus_client import Counter, Gauge, start_http_server

from common import config
from common.streaming import build_consumer, poll_batch

client = clickhouse_connect.get_client(
    host=config.CLICKHOUSE_HOST, port=config.CLICKHOUSE_PORT,
    database=config.CLICKHOUSE_DATABASE,
    username=config.CLICKHOUSE_USER, password=config.CLICKHOUSE_PASSWORD,
)

WRITTEN = Counter("iot_windows_written_total", "Окон записано в ClickHouse")
DLQ = Counter("iot_dlq_total", "Ошибочные сообщения iot-windows")
DEVICES = Gauge("iot_devices_seen", "Уникальных устройств в прогоне")
ANOMALIES = Gauge("iot_anomalies_last_batch", "Аномалии в последнем пакете")


def parse_ts(value: str) -> datetime:
    """Spark отдаёт границы окна строкой '2026-12-25 21:40:10' -> datetime."""
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def run() -> None:
    start_http_server(9104)
    consumer = build_consumer("iot-window-writer", [config.IOT_WINDOWS_TOPIC])
    devices = set()
    print("[iot-writer] стартовал")
    while True:
        records = poll_batch(consumer, timeout_s=1.0, max_records=500)
        if not records:
            continue
        rows, anomalies = [], 0
        for msg in records:
            try:
                w = json.loads(msg.value().decode("utf-8"))
                rows.append((w["device_id"],
                             parse_ts(w["window_start"]),
                             parse_ts(w["window_end"]),
                             int(w["n"]), int(w["anomalies"]), float(w["avg_temp"])))
                anomalies += int(w["anomalies"])
                devices.add(w["device_id"])
            except (json.JSONDecodeError, KeyError, ValueError):
                DLQ.inc()
        if rows:
            client.insert("iot_windows", rows,
                          column_names=["device_id", "window_start", "window_end",
                                        "n", "anomalies", "avg_temp"])
            WRITTEN.inc(len(rows))
            ANOMALIES.set(anomalies)
            DEVICES.set(len(devices))
            consumer.commit(asynchronous=False)
            print(f"[iot-writer] записано окон: {len(rows)} (аномалий: {anomalies})")


if __name__ == "__main__":
    run()
