"""Nodo Worker: consume tareas XML/SOAP desde RabbitMQ con ACK manual y tolerancia a fallos."""

from __future__ import annotations

import json
import logging
from pathlib import Path
import signal
import socket
import sys
import time

import pika
from pika.exceptions import AMQPConnectionError, AMQPError, StreamLostError

from src.config import AppConfig
from src.processor import process_chunk

READY_FILE = Path("/tmp/worker_ready")
HEARTBEAT_FILE = Path("/tmp/worker_alive")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [WORKER] %(levelname)s %(message)s",
)
logger = logging.getLogger("worker")


class WorkerNode:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.worker_id = socket.gethostname()
        self.stop_requested = False
        self.in_flight = False
        self.chunks_processed = 0

    def request_stop(self, signum: int, _frame: object) -> None:
        logger.warning("Señal %s recibida en %s; iniciando apagado controlado...", signum, self.worker_id)
        self.stop_requested = True

    def _connect(self) -> pika.BlockingConnection:
        creds = pika.PlainCredentials(self.cfg.rabbitmq_user, self.cfg.rabbitmq_pass)
        params = pika.ConnectionParameters(
            host=self.cfg.rabbitmq_host,
            port=self.cfg.rabbitmq_port,
            virtual_host=self.cfg.rabbitmq_vhost,
            credentials=creds,
            heartbeat=self.cfg.amqp_heartbeat,
            blocked_connection_timeout=30,
            connection_attempts=3,
            retry_delay=1.0,
        )
        return pika.BlockingConnection(params)

    @staticmethod
    def _touch(path: Path) -> None:
        try:
            path.write_text(str(time.time()), encoding="utf-8")
        except OSError:
            pass

    @staticmethod
    def _remove(path: Path) -> None:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass

    def run(self) -> None:
        logger.setLevel(getattr(logging, self.cfg.log_level.upper(), logging.INFO))
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)
        self._touch(HEARTBEAT_FILE)

        backoff = 1.0
        while not self.stop_requested:
            connection = None
            try:
                logger.info(
                    "Worker %s conectando a RabbitMQ (%s:%s)...",
                    self.worker_id,
                    self.cfg.rabbitmq_host,
                    self.cfg.rabbitmq_port,
                )
                connection = self._connect()
                channel = connection.channel()
                channel.queue_declare(queue=self.cfg.tasks_queue, durable=True)
                channel.queue_declare(queue=self.cfg.results_queue, durable=True)
                channel.confirm_delivery()
                channel.basic_qos(prefetch_count=self.cfg.worker_prefetch)

                self._touch(READY_FILE)
                self._touch(HEARTBEAT_FILE)
                backoff = 1.0
                logger.info(
                    "Worker %s listo (prefetch=%d). Esperando tareas en '%s'...",
                    self.worker_id,
                    self.cfg.worker_prefetch,
                    self.cfg.tasks_queue,
                )

                def on_message(ch, method, _properties, body: bytes) -> None:
                    self.in_flight = True
                    delivery_tag = method.delivery_tag
                    try:
                        if self.stop_requested:
                            ch.basic_nack(delivery_tag=delivery_tag, requeue=True)
                            return

                        task = json.loads(body.decode("utf-8"))
                        job_id = task["job_id"]
                        chunk_id = int(task["chunk_id"])
                        hash_rounds = int(task.get("hash_rounds", self.cfg.default_hash_rounds))
                        xml_list: list[str] = task["xml_list"]

                        t0 = time.perf_counter()
                        partial = process_chunk(xml_list, self.cfg.hmac_secret, hash_rounds)
                        elapsed_ms = (time.perf_counter() - t0) * 1000.0

                        if self.stop_requested:
                            logger.warning(
                                "Apagado solicitado durante chunk %d (job %s); reencolando sin ACK.",
                                chunk_id,
                                job_id,
                            )
                            ch.basic_nack(delivery_tag=delivery_tag, requeue=True)
                            return

                        result_payload = {
                            "job_id": job_id,
                            "chunk_id": chunk_id,
                            "worker_id": self.worker_id,
                            "elapsed_ms": round(elapsed_ms, 3),
                            "partial": partial,
                        }
                        ch.basic_publish(
                            exchange="",
                            routing_key=self.cfg.results_queue,
                            body=json.dumps(result_payload).encode("utf-8"),
                            properties=pika.BasicProperties(delivery_mode=2),
                            mandatory=False,
                        )
                        ch.basic_ack(delivery_tag=delivery_tag)
                        self.chunks_processed += 1
                        self._touch(HEARTBEAT_FILE)
                        if self.chunks_processed % 10 == 0:
                            logger.info(
                                "Worker %s procesó %d chunks (último: job=%s chunk=%d en %.1f ms)",
                                self.worker_id,
                                self.chunks_processed,
                                job_id[:8],
                                chunk_id,
                                elapsed_ms,
                            )
                    except Exception as exc:
                        logger.exception("Error procesando mensaje; reencolando: %s", exc)
                        try:
                            ch.basic_nack(delivery_tag=delivery_tag, requeue=True)
                        except AMQPError:
                            pass
                    finally:
                        self.in_flight = False

                channel.basic_consume(
                    queue=self.cfg.tasks_queue,
                    on_message_callback=on_message,
                    auto_ack=False,
                )

                while not self.stop_requested:
                    connection.process_data_events(time_limit=0.5)
                    self._touch(HEARTBEAT_FILE)

                logger.info("Worker %s finalizando consumo tras señal de parada.", self.worker_id)
                try:
                    channel.stop_consuming()
                except AMQPError:
                    pass

            except (AMQPConnectionError, StreamLostError, AMQPError, OSError) as exc:
                self._remove(READY_FILE)
                if self.stop_requested:
                    break
                logger.warning(
                    "Conexión RabbitMQ perdida (%s). Reintentando en %.1fs...",
                    exc,
                    backoff,
                )
                self._touch(HEARTBEAT_FILE)
                time.sleep(backoff)
                backoff = min(backoff * 1.5, 10.0)
            finally:
                self._remove(READY_FILE)
                if connection is not None and connection.is_open:
                    try:
                        connection.close()
                    except AMQPError:
                        pass

        self._remove(HEARTBEAT_FILE)
        logger.info("Worker %s detenido limpiamente. Total chunks: %d", self.worker_id, self.chunks_processed)


def main() -> None:
    cfg = AppConfig.from_env()
    WorkerNode(cfg).run()
    sys.exit(0)


if __name__ == "__main__":
    main()
