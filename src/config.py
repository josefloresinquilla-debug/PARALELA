"""Configuración centralizada basada en variables de entorno (sin IPs ni parámetros fijos)."""

from dataclasses import dataclass
import os


def _get_int(name: str, default: int) -> int:
    val = os.getenv(name)
    if val is None or val == "":
        return default
    return int(val)


@dataclass(frozen=True)
class AppConfig:
    rabbitmq_host: str
    rabbitmq_port: int
    rabbitmq_user: str
    rabbitmq_pass: str
    rabbitmq_vhost: str
    tasks_queue: str
    results_queue: str
    default_chunk_size: int
    default_hash_rounds: int
    default_seed: int
    hmac_secret: str
    master_host: str
    master_port: int
    worker_prefetch: int
    amqp_heartbeat: int
    log_level: str

    @classmethod
    def from_env(cls) -> "AppConfig":
        return cls(
            rabbitmq_host=os.getenv("RABBITMQ_HOST", "rabbitmq-service"),
            rabbitmq_port=_get_int("RABBITMQ_PORT", 5672),
            rabbitmq_user=os.getenv("RABBITMQ_USER", "paralela"),
            rabbitmq_pass=os.getenv("RABBITMQ_PASS", "paralela123"),
            rabbitmq_vhost=os.getenv("RABBITMQ_VHOST", "/"),
            tasks_queue=os.getenv("TASKS_QUEUE", "xml_tasks_queue"),
            results_queue=os.getenv("RESULTS_QUEUE", "xml_results_queue"),
            default_chunk_size=_get_int("DEFAULT_CHUNK_SIZE", 100),
            default_hash_rounds=_get_int("DEFAULT_HASH_ROUNDS", 2000),
            default_seed=_get_int("DEFAULT_SEED", 42),
            hmac_secret=os.getenv("HMAC_SECRET", "paralela-soap-secret-2026"),
            master_host=os.getenv("MASTER_HOST", "0.0.0.0"),
            master_port=_get_int("MASTER_PORT", 8000),
            worker_prefetch=_get_int("WORKER_PREFETCH", 1),
            amqp_heartbeat=_get_int("AMQP_HEARTBEAT", 5),
            log_level=os.getenv("LOG_LEVEL", "INFO"),
        )
