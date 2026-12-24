"""Часть 2. Генератор телеметрии IoT-устройств."""
import argparse
import random
import time
from datetime import datetime, timezone

from common import config
from common.streaming import build_producer, produce_json


def make_reading(device: int, now: datetime) -> dict:
    if random.random() < config.IOT_ANOMALY_RATE:
        temp = random.choice([
            random.uniform(-5.0, config.IOT_TEMP_MIN - 0.5),
            random.uniform(config.IOT_TEMP_MAX + 0.5, 25.0),
        ])
    else:
        temp = random.uniform(config.IOT_TEMP_MIN, config.IOT_TEMP_MAX)
    return {
        "device_id": f"sensor-{device:03d}",
        "ts": now.isoformat(),
        "temperature": round(temp, 2),
    }


def run(rounds: int = 120, sleep_s: float = 1.0) -> None:
    producer = build_producer()
    for i in range(rounds):
        now = datetime.now(timezone.utc)
        for device in range(1, config.IOT_DEVICES + 1):
            reading = make_reading(device, now)
            produce_json(producer, config.IOT_READINGS_TOPIC, reading["device_id"], reading)
        producer.flush(timeout=10)
        print(f"[iot-gen] раунд {i + 1}/{rounds}, устройств: {config.IOT_DEVICES}")
        time.sleep(sleep_s)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=120)
    parser.add_argument("--sleep", type=float, default=1.0)
    args = parser.parse_args()
    random.seed(config.RANDOM_SEED)
    run(args.rounds, args.sleep)
