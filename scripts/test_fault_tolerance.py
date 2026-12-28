"""Prueba formal de tolerancia a fallos: eliminación de un Pod Worker en vivo durante la ejecución."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

import requests

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.config import AppConfig
from src.sequential import run_sequential
from scripts.run_benchmarks import wait_for_workers


def _run_cmd(cmd: list[str]) -> str:
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()


def main() -> None:
    cfg = AppConfig.from_env()
    parser = argparse.ArgumentParser(description="Prueba en vivo de tolerancia a fallos con kubectl delete pod")
    parser.add_argument("--count", type=int, default=30000)
    parser.add_argument("--chunk-size", type=int, default=100)
    parser.add_argument("--rounds", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--replicas", type=int, default=4)
    parser.add_argument("--url", type=str, default="http://localhost:30080")
    parser.add_argument("--force-kill", action="store_true", help="Usa --grace-period=0 --force (SIGKILL)")
    parser.add_argument(
        "--out",
        type=Path,
        default=ROOT / "results" / "fault_tolerance_result.json",
    )
    args = parser.parse_args()

    print(f"Preparando clúster con {args.replicas} réplicas Worker...")
    wait_for_workers(args.replicas, args.url)

    print("Calculando referencia secuencial exacta...")
    seq_ref = run_sequential(
        num_comprobantes=args.count,
        seed=args.seed,
        hash_rounds=args.rounds,
        hmac_secret=cfg.hmac_secret,
        chunk_size=args.chunk_size,
    )["consolidated"]

    print(f"Lanzando lote de {args.count} comprobantes (chunks de {args.chunk_size})...")
    resp = requests.post(
        f"{args.url}/jobs",
        json={
            "num_comprobantes": args.count,
            "chunk_size": args.chunk_size,
            "seed": args.seed,
            "hash_rounds": args.rounds,
            "wait": False,
        },
        timeout=60,
    )
    resp.raise_for_status()
    job_id = resp.json()["job_id"]

    pod_killed: str | None = None
    chunks_at_kill: int = 0
    kill_time_s: float = 0.0
    t_start = time.perf_counter()

    while True:
        data = requests.get(f"{args.url}/jobs/{job_id}", timeout=15).json()
        done = data["chunks_completed"]
        total = data["total_chunks"]

        if pod_killed is None and done >= max(10, total // 6):
            pods = _run_cmd([
                "kubectl",
                "get",
                "pods",
                "-l",
                "app=worker",
                "-o",
                "jsonpath={.items[*].metadata.name}",
            ]).split()
            if pods:
                pod_killed = pods[0]
                chunks_at_kill = done
                kill_time_s = round(time.perf_counter() - t_start, 3)
                cmd = ["kubectl", "delete", "pod", pod_killed, "--wait=false"]
                if args.force_kill:
                    cmd.extend(["--grace-period=0", "--force"])
                print(
                    f"\n[FALLO INYECTADO @ {kill_time_s}s | {done}/{total} chunks] "
                    f"Ejecutando: {' '.join(cmd)}"
                )
                _run_cmd(cmd)

        if data["status"] == "COMPLETED":
            break
        if data["status"] == "FAILED":
            raise RuntimeError(f"Job falló: {data.get('error_message')}")
        time.sleep(0.2)

    exact_match = data["consolidated"] == seq_ref
    pods_after = _run_cmd([
        "kubectl",
        "get",
        "pods",
        "-l",
        "app=worker",
        "-o",
        "wide",
    ])

    summary = {
        "job_id": job_id,
        "num_comprobantes": args.count,
        "replicas_configured": args.replicas,
        "pod_deleted": pod_killed,
        "force_kill": args.force_kill,
        "kill_at_elapsed_s": kill_time_s,
        "chunks_completed_at_kill": chunks_at_kill,
        "total_chunks": data["total_chunks"],
        "chunks_completed_final": data["chunks_completed"],
        "t_distributed_s": data["t_distributed_s"],
        "duplicate_chunks_ignored": data["duplicate_chunks_ignored"],
        "workers_participated": data["worker_chunks"],
        "exact_match_with_sequential": exact_match,
        "seq_integrity_sha256": seq_ref["integrity_digest_sha256"],
        "par_integrity_sha256": data["consolidated"]["integrity_digest_sha256"],
        "pods_after_recovery": pods_after,
    }

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    print("\n=== RESULTADO DE TOLERANCIA A FALLOS ===")
    print(f"Pod eliminado           : {pod_killed} (@ {kill_time_s}s, {chunks_at_kill}/{data['total_chunks']} chunks)")
    print(f"Chunks finales          : {data['chunks_completed']}/{data['total_chunks']}")
    print(f"Duplicados descartados  : {data['duplicate_chunks_ignored']}")
    print(f"Tiempo total distribuido: {data['t_distributed_s']:.3f}s")
    print(f"Workers participantes   : {data['worker_chunks']}")
    print(f"Coincidencia EXACTA Seq : {exact_match}")
    print(f"SHA-256 Secuencial      : {seq_ref['integrity_digest_sha256']}")
    print(f"SHA-256 Distribuido     : {data['consolidated']['integrity_digest_sha256']}")
    if not exact_match:
        raise AssertionError("¡El resultado distribuido tras la caída del Pod NO coincide con el secuencial!")


if __name__ == "__main__":
    main()
