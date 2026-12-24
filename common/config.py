"""Централизованная конфигурация стенда. Значения берутся из переменных окружения."""
import os


def env_str(name: str, default: str) -> str:
    return os.environ.get(name, default)


def env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, ""))
    except ValueError:
        return default


def env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, ""))
    except ValueError:
        return default


# ---------- Kafka ----------
KAFKA_BOOTSTRAP_SERVERS = env_str(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:29091,localhost:29092,localhost:29093"
)
PARTITIONS = env_int("PARTITIONS", 3)
REPLICATION_FACTOR = env_int("REPLICATION_FACTOR", 3)
STATE_DIR = env_str("STATE_DIR", "/state")

# ---------- Часть 4: рекомендации (старые имена сохранены) ----------
MOVIES_TOPIC = env_str("MOVIES_TOPIC", "movies")
USER_EVENTS_TOPIC = env_str("USER_EVENTS_TOPIC", "user-events")
RECOMMENDATIONS_TOPIC = env_str("RECOMMENDATIONS_TOPIC", "recommendations")
RECOMMENDER_GROUP = env_str("RECOMMENDER_GROUP", "movie-recommender")
MOVIES_CSV = env_str("MOVIES_CSV", "data/top10K-TMDB-movies.csv")
TOP_N = env_int("TOP_N", 10)
ENGINE_USERS = env_int("ENGINE_USERS", 300)
EVENTS_PER_SECOND = env_int("EVENTS_PER_SECOND", 5)
RANDOM_SEED = env_int("RANDOM_SEED", 42)

# ---------- Часть 1: логи ----------
WEB_LOGS_TOPIC = env_str("WEB_LOGS_TOPIC", "web-logs")
ERROR_LOGS_TOPIC = env_str("ERROR_LOGS_TOPIC", "error-logs")
DEBUG_LOGS_TOPIC = env_str("DEBUG_LOGS_TOPIC", "debug-logs")
LOG_PROCESSOR_GROUP = env_str("LOG_PROCESSOR_GROUP", "log-processor")

# ---------- Часть 2: IoT ----------
IOT_READINGS_TOPIC = env_str("IOT_READINGS_TOPIC", "iot-readings")
IOT_WINDOWS_TOPIC = env_str("IOT_WINDOWS_TOPIC", "iot-windows")
IOT_DEVICES = env_int("IOT_DEVICES", 120)
IOT_TEMP_MIN = env_float("IOT_TEMP_MIN", 2.0)
IOT_TEMP_MAX = env_float("IOT_TEMP_MAX", 8.0)
IOT_ANOMALY_RATE = env_float("IOT_ANOMALY_RATE", 0.03)

# ---------- Часть 3: фрод ----------
TRANSACTIONS_TOPIC = env_str("TRANSACTIONS_TOPIC", "transactions")
FRAUD_ALERTS_TOPIC = env_str("FRAUD_ALERTS_TOPIC", "fraud-alerts")
FRAUD_DETECTOR_GROUP = env_str("FRAUD_DETECTOR_GROUP", "fraud-detector")
FRAUD_AMOUNT_THRESHOLD = env_float("FRAUD_AMOUNT_THRESHOLD", 1200.0)
FRAUD_ATTEMPTS_WINDOW_MIN = env_int("FRAUD_ATTEMPTS_WINDOW_MIN", 10)
FRAUD_ATTEMPTS_THRESHOLD = env_int("FRAUD_ATTEMPTS_THRESHOLD", 5)
FRAUD_CARDS_WINDOW_MIN = env_int("FRAUD_CARDS_WINDOW_MIN", 60)
FRAUD_CARDS_THRESHOLD = env_int("FRAUD_CARDS_THRESHOLD", 4)
FRAUD_MODEL_PATH = env_str("FRAUD_MODEL_PATH", "/state/fraud-model.joblib")

# ---------- Часть 5: ETL ----------
OLIST_ORDERS_TOPIC = env_str("OLIST_ORDERS_TOPIC", "olist.orders")
OLIST_ITEMS_TOPIC = env_str("OLIST_ITEMS_TOPIC", "olist.items")
OLIST_PAYMENTS_TOPIC = env_str("OLIST_PAYMENTS_TOPIC", "olist.payments")
ETL_LOADER_GROUP = env_str("ETL_LOADER_GROUP", "olist-loader")
ETL_DLQ_TOPIC = env_str("ETL_DLQ_TOPIC", "etl-dlq")
OLIST_DATA_DIR = env_str("OLIST_DATA_DIR", "data/olist")
CLICKHOUSE_HOST = env_str("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = env_int("CLICKHOUSE_PORT", 8123)
CLICKHOUSE_DATABASE = env_str("CLICKHOUSE_DATABASE", "kafka_labs")
CLICKHOUSE_USER = env_str("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = env_str("CLICKHOUSE_PASSWORD", "")
