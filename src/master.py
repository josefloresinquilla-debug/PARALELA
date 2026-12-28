"""Nodo Master: recibe/genera lotes, particiona tareas hacia RabbitMQ y reduce resultados atómicamente."""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import json
import logging
import math
import threading
import time
from typing import Any
import uuid

from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import HTMLResponse
import pika
from pika.exceptions import AMQPConnectionError, AMQPError, StreamLostError
from pydantic import BaseModel, Field

from src.config import AppConfig
from src.generator import generate_comprobante_xml
from src.processor import (
    create_empty_accumulator,
    finalize_consolidated,
    merge_partial_results,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [MASTER] %(levelname)s %(message)s",
)
logger = logging.getLogger("master")


@dataclass
class JobState:
    job_id: str
    num_comprobantes: int
    chunk_size: int
    total_chunks: int
    seed: int
    hash_rounds: int
    t_generation_s: float
    created_at_wall: float
    dispatch_start_perf: float
    status: str = "RUNNING"
    t_enqueue_s: float = 0.0
    completed_at_perf: float | None = None
    duplicate_chunks_ignored: int = 0
    worker_chunks: dict[str, int] = field(default_factory=dict)
    worker_items: dict[str, int] = field(default_factory=dict)
    worker_compute_ms_sum: float = 0.0
    processed_chunks: set[int] = field(default_factory=set)
    accumulator: dict[str, Any] = field(default_factory=create_empty_accumulator)
    consolidated: dict[str, Any] | None = None
    error_message: str | None = None
    lock: threading.RLock = field(default_factory=threading.RLock)
    done_event: threading.Event = field(default_factory=threading.Event)

    def to_dict(self, include_consolidated: bool = True) -> dict[str, Any]:
        with self.lock:
            done_count = len(self.processed_chunks)
            elapsed_dist = (
                (self.completed_at_perf - self.dispatch_start_perf)
                if self.completed_at_perf is not None
                else (time.perf_counter() - self.dispatch_start_perf)
            )
            t_total = self.t_generation_s + elapsed_dist
            throughput_dist = (
                self.num_comprobantes / elapsed_dist if elapsed_dist > 0 else 0.0
            )
            throughput_total = self.num_comprobantes / t_total if t_total > 0 else 0.0

            payload: dict[str, Any] = {
                "job_id": self.job_id,
                "status": self.status,
                "num_comprobantes": self.num_comprobantes,
                "chunk_size": self.chunk_size,
                "total_chunks": self.total_chunks,
                "chunks_completed": done_count,
                "progress_pct": round((done_count / self.total_chunks) * 100.0, 2)
                if self.total_chunks > 0
                else 100.0,
                "seed": self.seed,
                "hash_rounds": self.hash_rounds,
                "t_generation_s": round(self.t_generation_s, 6),
                "t_enqueue_s": round(self.t_enqueue_s, 6),
                "t_distributed_s": round(elapsed_dist, 6),
                "t_total_s": round(t_total, 6),
                "throughput_distributed_per_s": round(throughput_dist, 2),
                "throughput_total_per_s": round(throughput_total, 2),
                "worker_compute_ms_sum": round(self.worker_compute_ms_sum, 2),
                "duplicate_chunks_ignored": self.duplicate_chunks_ignored,
                "active_workers_seen": len(self.worker_chunks),
                "worker_chunks": dict(sorted(self.worker_chunks.items())),
                "worker_items": dict(sorted(self.worker_items.items())),
                "error_message": self.error_message,
            }
            if include_consolidated and self.consolidated is not None:
                payload["consolidated"] = self.consolidated
            return payload


class MasterCoordinator:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.jobs_lock = threading.RLock()
        self.jobs: dict[str, JobState] = {}
        self.reducer_ready = threading.Event()
        self.stop_event = threading.Event()
        self.reducer_thread: threading.Thread | None = None

    def _new_connection(self) -> pika.BlockingConnection:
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

    def start(self) -> None:
        logger.setLevel(getattr(logging, self.cfg.log_level.upper(), logging.INFO))
        self.reducer_thread = threading.Thread(
            target=self._run_result_consumer,
            name="result-reducer",
            daemon=True,
        )
        self.reducer_thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self.reducer_thread is not None:
            self.reducer_thread.join(timeout=3.0)

    def _run_result_consumer(self) -> None:
        backoff = 1.0
        while not self.stop_event.is_set():
            connection = None
            try:
                logger.info(
                    "Master conectando reductor de resultados a RabbitMQ (%s:%s)...",
                    self.cfg.rabbitmq_host,
                    self.cfg.rabbitmq_port,
                )
                connection = self._new_connection()
                channel = connection.channel()
                channel.queue_declare(queue=self.cfg.tasks_queue, durable=True)
                channel.queue_declare(queue=self.cfg.results_queue, durable=True)
                channel.basic_qos(prefetch_count=32)

                self.reducer_ready.set()
                backoff = 1.0
                logger.info("Reductor del Master listo en cola '%s'.", self.cfg.results_queue)

                def on_result(ch, method, _properties, body: bytes) -> None:
                    delivery_tag = method.delivery_tag
                    try:
                        msg = json.loads(body.decode("utf-8"))
                        job_id = msg["job_id"]
                        chunk_id = int(msg["chunk_id"])
                        worker_id = str(msg["worker_id"])
                        elapsed_ms = float(msg.get("elapsed_ms", 0.0))
                        partial = msg["partial"]

                        with self.jobs_lock:
                            job = self.jobs.get(job_id)

                        if job is None:
                            logger.warning(
                                "Resultado huérfano ignorado (job=%s, chunk=%d).",
                                job_id,
                                chunk_id,
                            )
                            ch.basic_ack(delivery_tag=delivery_tag)
                            return

                        # Exclusión mutua + Idempotencia + Reducción atómica
                        with job.lock:
                            if chunk_id in job.processed_chunks:
                                job.duplicate_chunks_ignored += 1
                                logger.warning(
                                    "Duplicado detectado y descartado: job=%s chunk=%d worker=%s",
                                    job_id[:8],
                                    chunk_id,
                                    worker_id,
                                )
                                ch.basic_ack(delivery_tag=delivery_tag)
                                return

                            job.processed_chunks.add(chunk_id)
                            merge_partial_results(job.accumulator, partial)
                            job.worker_chunks[worker_id] = job.worker_chunks.get(worker_id, 0) + 1
                            job.worker_items[worker_id] = (
                                job.worker_items.get(worker_id, 0) + partial["num_comprobantes"]
                            )
                            job.worker_compute_ms_sum += elapsed_ms

                            if len(job.processed_chunks) == job.total_chunks:
                                job.completed_at_perf = time.perf_counter()
                                job.consolidated = finalize_consolidated(job.accumulator)
                                job.status = "COMPLETED"
                                job.done_event.set()
                                logger.info(
                                    "Job %s COMPLETADO (%d chunks, %d comprobantes) en %.3fs (dup_ignorados=%d)",
                                    job.job_id[:8],
                                    job.total_chunks,
                                    job.num_comprobantes,
                                    job.completed_at_perf - job.dispatch_start_perf,
                                    job.duplicate_chunks_ignored,
                                )

                        ch.basic_ack(delivery_tag=delivery_tag)
                    except Exception as exc:
                        logger.exception("Error reduciendo resultado: %s", exc)
                        try:
                            ch.basic_nack(delivery_tag=delivery_tag, requeue=True)
                        except AMQPError:
                            pass

                channel.basic_consume(
                    queue=self.cfg.results_queue,
                    on_message_callback=on_result,
                    auto_ack=False,
                )

                while not self.stop_event.is_set():
                    connection.process_data_events(time_limit=0.5)

            except (AMQPConnectionError, StreamLostError, AMQPError, OSError) as exc:
                self.reducer_ready.clear()
                if self.stop_event.is_set():
                    break
                logger.warning("Reductor perdió conexión con RabbitMQ (%s). Reintento en %.1fs", exc, backoff)
                time.sleep(backoff)
                backoff = min(backoff * 1.5, 10.0)
            finally:
                self.reducer_ready.clear()
                if connection is not None and connection.is_open:
                    try:
                        connection.close()
                    except AMQPError:
                        pass

    def _publish_chunks(
        self,
        job: JobState,
        chunks: list[list[str]],
    ) -> None:
        connection = None
        try:
            connection = self._new_connection()
            channel = connection.channel()
            channel.queue_declare(queue=self.cfg.tasks_queue, durable=True)
            channel.confirm_delivery()

            t_enq_start = time.perf_counter()
            props = pika.BasicProperties(delivery_mode=2)
            for chunk_id, xml_list in enumerate(chunks):
                payload = {
                    "job_id": job.job_id,
                    "chunk_id": chunk_id,
                    "total_chunks": job.total_chunks,
                    "hash_rounds": job.hash_rounds,
                    "xml_list": xml_list,
                }
                channel.basic_publish(
                    exchange="",
                    routing_key=self.cfg.tasks_queue,
                    body=json.dumps(payload).encode("utf-8"),
                    properties=props,
                    mandatory=False,
                )
            with job.lock:
                job.t_enqueue_s = time.perf_counter() - t_enq_start
            logger.info(
                "Job %s: %d chunks (%d comprobantes) encolados en %.3fs",
                job.job_id[:8],
                job.total_chunks,
                job.num_comprobantes,
                job.t_enqueue_s,
            )
        except Exception as exc:
            logger.exception("Error publicando tareas del job %s: %s", job.job_id, exc)
            with job.lock:
                job.status = "FAILED"
                job.error_message = str(exc)
                job.done_event.set()
        finally:
            if connection is not None and connection.is_open:
                try:
                    connection.close()
                except AMQPError:
                    pass

    def submit_batch(
        self,
        xml_docs: list[str],
        chunk_size: int,
        seed: int,
        hash_rounds: int,
        t_generation_s: float,
        wait: bool = False,
        timeout_s: float = 600.0,
    ) -> JobState:
        if not self.reducer_ready.is_set():
            raise HTTPException(status_code=503, detail="Master no conectado aún a RabbitMQ")

        num_comprobantes = len(xml_docs)
        if num_comprobantes <= 0:
            raise HTTPException(status_code=400, detail="El lote debe tener al menos 1 comprobante")

        chunks = [
            xml_docs[start : start + chunk_size]
            for start in range(0, num_comprobantes, chunk_size)
        ]
        total_chunks = len(chunks)
        job_id = str(uuid.uuid4())

        job = JobState(
            job_id=job_id,
            num_comprobantes=num_comprobantes,
            chunk_size=chunk_size,
            total_chunks=total_chunks,
            seed=seed,
            hash_rounds=hash_rounds,
            t_generation_s=t_generation_s,
            created_at_wall=time.time(),
            dispatch_start_perf=time.perf_counter(),
        )
        with self.jobs_lock:
            self.jobs[job_id] = job

        # Publicación en hilo independiente si wait=False o solapada con consumo en paralelo
        pub_thread = threading.Thread(
            target=self._publish_chunks,
            args=(job, chunks),
            name=f"pub-{job_id[:8]}",
            daemon=True,
        )
        pub_thread.start()

        if wait:
            finished = job.done_event.wait(timeout=timeout_s)
            if not finished:
                raise HTTPException(
                    status_code=504,
                    detail=f"Timeout esperando finalización del job {job_id}",
                )
        return job

    def get_job(self, job_id: str) -> JobState:
        with self.jobs_lock:
            job = self.jobs.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail=f"Job {job_id} no encontrado")
        return job

    def list_jobs(self) -> list[dict[str, Any]]:
        with self.jobs_lock:
            jobs_copy = list(self.jobs.values())
        jobs_copy.sort(key=lambda j: j.created_at_wall, reverse=True)
        return [j.to_dict(include_consolidated=False) for j in jobs_copy[:25]]


cfg = AppConfig.from_env()
coordinator = MasterCoordinator(cfg)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    coordinator.start()
    yield
    coordinator.stop()


app = FastAPI(
    title="Master Coordinator - Procesamiento Distribuido XML/SOAP",
    version="1.0.0",
    lifespan=lifespan,
)


class CreateJobRequest(BaseModel):
    num_comprobantes: int = Field(default=20000, ge=1, le=100000)
    chunk_size: int = Field(default_factory=lambda: cfg.default_chunk_size, ge=1, le=5000)
    seed: int = Field(default_factory=lambda: cfg.default_seed)
    hash_rounds: int = Field(default_factory=lambda: cfg.default_hash_rounds, ge=1, le=5000)
    wait: bool = Field(default=False)
    timeout_s: float = Field(default=600.0, ge=1.0, le=3600.0)


@app.get("/", response_class=HTMLResponse)
def dashboard() -> str:
    jobs = coordinator.list_jobs()
    rows = ""
    for j in jobs:
        rows += (
            f"<tr><td>{j['job_id'][:8]}</td><td>{j['status']}</td>"
            f"<td>{j['num_comprobantes']}</td><td>{j['chunks_completed']}/{j['total_chunks']}</td>"
            f"<td>{j['active_workers_seen']}</td><td>{j['t_distributed_s']:.3f}s</td>"
            f"<td>{j['throughput_distributed_per_s']:.1f}/s</td>"
            f"<td>{j['duplicate_chunks_ignored']}</td></tr>"
        )
    return f"""<!DOCTYPE html>
<html lang="es"><head><meta charset="utf-8"><title>Master XML/SOAP Distribuido</title>
<style>body{{font-family:system-ui,sans-serif;margin:2rem;background:#0f172a;color:#e2e8f0}}
table{{border-collapse:collapse;width:100%;margin-top:1rem}}th,td{{border:1px solid #334155;padding:.5rem .75rem;text-align:left}}
th{{background:#1e293b}}code{{background:#1e293b;padding:2px 6px;border-radius:4px}}</style></head>
<body><h1>Master Coordinator — XML/SOAP Distribuido</h1>
<p>Broker: <code>{cfg.rabbitmq_host}:{cfg.rabbitmq_port}</code> | Estado Reductor: <b>{'READY' if coordinator.reducer_ready.is_set() else 'CONNECTING'}</b></p>
<table><thead><tr><th>Job</th><th>Estado</th><th>Comprobantes</th><th>Chunks</th><th>Workers</th><th>T_dist</th><th>Throughput</th><th>Dup. Ignorados</th></tr></thead>
<tbody>{rows or '<tr><td colspan="8">Sin ejecuciones todavía</td></tr>'}</tbody></table></body></html>"""


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "alive"}


@app.get("/ready")
def ready() -> dict[str, str]:
    if not coordinator.reducer_ready.is_set():
        raise HTTPException(status_code=503, detail="RabbitMQ reducer not ready")
    return {"status": "ready"}


@app.post("/jobs")
def create_job(req: CreateJobRequest) -> dict[str, Any]:
    t0 = time.perf_counter()
    xml_docs = [
        generate_comprobante_xml(i, req.seed, cfg.hmac_secret)
        for i in range(req.num_comprobantes)
    ]
    t_gen = time.perf_counter() - t0
    job = coordinator.submit_batch(
        xml_docs=xml_docs,
        chunk_size=req.chunk_size,
        seed=req.seed,
        hash_rounds=req.hash_rounds,
        t_generation_s=t_gen,
        wait=req.wait,
        timeout_s=req.timeout_s,
    )
    return job.to_dict(include_consolidated=req.wait)


@app.post("/jobs/upload")
async def upload_job(
    file: UploadFile = File(...),
    chunk_size: int = Form(default=100),
    hash_rounds: int = Form(default=2000),
    wait: bool = Form(default=False),
) -> dict[str, Any]:
    t0 = time.perf_counter()
    raw = await file.read()
    lines = raw.decode("utf-8").splitlines()
    xml_docs = [json.loads(line)["xml"] for line in lines if line.strip()]
    t_gen = time.perf_counter() - t0
    job = coordinator.submit_batch(
        xml_docs=xml_docs,
        chunk_size=chunk_size,
        seed=0,
        hash_rounds=hash_rounds,
        t_generation_s=t_gen,
        wait=wait,
    )
    return job.to_dict(include_consolidated=wait)


@app.get("/jobs")
def list_jobs() -> dict[str, Any]:
    return {"jobs": coordinator.list_jobs()}


@app.get("/jobs/{job_id}")
def get_job(job_id: str) -> dict[str, Any]:
    job = coordinator.get_job(job_id)
    return job.to_dict(include_consolidated=True)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "src.master:app",
        host=cfg.master_host,
        port=cfg.master_port,
        log_level=cfg.log_level.lower(),
    )
