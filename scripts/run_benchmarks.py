"""Suite automatizada de pruebas de desempeño: Secuencial vs Kubernetes (P = 1, 2, 4)."""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
import statistics
import subprocess
import sys
import time
from typing import Any

import requests

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.config import AppConfig
from src.sequential import run_sequential


def _run_cmd(cmd: list[str]) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return proc.stdout.strip()


def wait_for_workers(replicas: int, master_url: str, timeout_s: int = 120) -> None:
    print(f"Escalando deployment/worker a {replicas} réplicas...")
    _run_cmd(["kubectl", "scale", "deployment/worker", f"--replicas={replicas}"])
    _run_cmd(["kubectl", "rollout", "status", "deployment/worker", f"--timeout={timeout_s}s"])

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        pods_data = json.loads(
            _run_cmd(["kubectl", "get", "pods", "-l", "app=worker", "-o", "json"])
        )
        active = [
            p for p in pods_data.get("items", [])
            if p.get("metadata", {}).get("deletionTimestamp") is None
        ]
        ready_count = sum(
            1
            for p in active
            if p.get("status", {}).get("phase") == "Running"
            and p.get("status", {}).get("containerStatuses")
            and all(cs.get("ready") for cs in p["status"]["containerStatuses"])
        )
        if len(active) == replicas and ready_count == replicas:
            break
        time.sleep(1.5)
    else:
        raise TimeoutError(f"Los {replicas} pods worker no alcanzaron estado Ready a tiempo.")

    # Esperar que Master esté listo y estabilice conexiones AMQP
    for _ in range(30):
        try:
            r = requests.get(f"{master_url}/ready", timeout=3)
            if r.status_code == 200:
                time.sleep(2.0)
                return
        except requests.RequestException:
            pass
        time.sleep(1.0)
    raise TimeoutError("Master no respondió /ready")


def run_k8s_job(
    master_url: str,
    num_comprobantes: int,
    chunk_size: int,
    seed: int,
    hash_rounds: int,
    poll_interval: float = 0.25,
) -> dict[str, Any]:
    resp = requests.post(
        f"{master_url}/jobs",
        json={
            "num_comprobantes": num_comprobantes,
            "chunk_size": chunk_size,
            "seed": seed,
            "hash_rounds": hash_rounds,
            "wait": False,
        },
        timeout=60,
    )
    resp.raise_for_status()
    job_id = resp.json()["job_id"]

    while True:
        r = requests.get(f"{master_url}/jobs/{job_id}", timeout=15)
        r.raise_for_status()
        data = r.json()
        if data["status"] == "COMPLETED":
            return data
        if data["status"] == "FAILED":
            raise RuntimeError(f"Job {job_id} falló: {data.get('error_message')}")
        time.sleep(poll_interval)


def main() -> None:
    cfg = AppConfig.from_env()
    parser = argparse.ArgumentParser(description="Benchmark Secuencial vs Kubernetes P=1,2,4")
    parser.add_argument("--count", type=int, default=30000, help="Comprobantes por corrida")
    parser.add_argument("--chunk-size", type=int, default=100, help="Tamaño de partición")
    parser.add_argument("--rounds", type=int, default=2000, help="Rondas SHA-256")
    parser.add_argument("--seed", type=int, default=42, help="Semilla PRNG")
    parser.add_argument("--runs", type=int, default=3, help="Repeticiones por configuración")
    parser.add_argument("--url", type=str, default="http://localhost:30080", help="URL del Master")
    parser.add_argument(
        "--out",
        type=Path,
        default=ROOT / "results" / "benchmark_results.json",
        help="Archivo JSON de resultados",
    )
    args = parser.parse_args()

    print(f"=== 1. Ejecutando baseline secuencial ({args.count} comprobantes, rounds={args.rounds}) ===")
    seq_runs: list[dict[str, Any]] = []
    for i in range(args.runs):
        res = run_sequential(
            num_comprobantes=args.count,
            seed=args.seed,
            hash_rounds=args.rounds,
            hmac_secret=cfg.hmac_secret,
            chunk_size=args.chunk_size,
        )
        seq_runs.append(res)
        print(
            f"  [Seq #{i+1}] t_proc={res['t_processing_s']:.3f}s | t_total={res['t_total_s']:.3f}s | "
            f"throughput={res['throughput_proc_per_s']:.1f} comp/s"
        )

    ref_consolidated = seq_runs[0]["consolidated"]
    seq_t_proc_mean = statistics.mean(r["t_processing_s"] for r in seq_runs)
    seq_t_total_mean = statistics.mean(r["t_total_s"] for r in seq_runs)

    parallel_results: dict[str, Any] = {}
    for p in (1, 2, 4):
        print(f"\n=== 2. Ejecutando clúster Kubernetes con P={p} réplicas Worker ===")
        wait_for_workers(p, args.url)

        # Warmup breve para estabilizar consumidores en RabbitMQ
        warmup = run_k8s_job(args.url, 400, 100, args.seed, 100)
        print(f"  [Warmup P={p}] workers activos observados={warmup['active_workers_seen']}")

        runs_p: list[dict[str, Any]] = []
        for i in range(args.runs):
            job = run_k8s_job(
                args.url,
                num_comprobantes=args.count,
                chunk_size=args.chunk_size,
                seed=args.seed,
                hash_rounds=args.rounds,
            )
            exact_match = job["consolidated"] == ref_consolidated
            if not exact_match:
                raise AssertionError(
                    f"DISCREPANCIA DE EXACTITUD en P={p} run={i+1}!\n"
                    f"Seq={ref_consolidated}\nPar={job['consolidated']}"
                )
            runs_p.append(job)
            print(
                f"  [P={p} #{i+1}] t_dist={job['t_distributed_s']:.3f}s | "
                f"t_total={job['t_total_s']:.3f}s | enq={job['t_enqueue_s']:.3f}s | "
                f"throughput={job['throughput_distributed_per_s']:.1f} comp/s | "
                f"exact_match={exact_match} | workers={job['worker_chunks']}"
            )

        t_dist_vals = [r["t_distributed_s"] for r in runs_p]
        t_tot_vals = [r["t_total_s"] for r in runs_p]
        thr_vals = [r["throughput_distributed_per_s"] for r in runs_p]

        parallel_results[str(p)] = {
            "replicas": p,
            "t_distributed_mean_s": round(statistics.mean(t_dist_vals), 4),
            "t_distributed_stdev_s": round(statistics.stdev(t_dist_vals) if len(t_dist_vals) > 1 else 0.0, 4),
            "t_total_mean_s": round(statistics.mean(t_tot_vals), 4),
            "t_enqueue_mean_s": round(statistics.mean(r["t_enqueue_s"] for r in runs_p), 4),
            "throughput_mean_per_s": round(statistics.mean(thr_vals), 2),
            "exact_match_all_runs": True,
            "sample_worker_chunks": runs_p[-1]["worker_chunks"],
            "sample_worker_items": runs_p[-1]["worker_items"],
            "runs": [
                {
                    "job_id": r["job_id"],
                    "t_generation_s": r["t_generation_s"],
                    "t_enqueue_s": r["t_enqueue_s"],
                    "t_distributed_s": r["t_distributed_s"],
                    "t_total_s": r["t_total_s"],
                    "throughput_distributed_per_s": r["throughput_distributed_per_s"],
                    "worker_chunks": r["worker_chunks"],
                    "duplicate_chunks_ignored": r["duplicate_chunks_ignored"],
                }
                for r in runs_p
            ],
        }

    # Calcular Speedup S_p = T_1 / T_p y Eficiencia E_p = S_p / P
    t1_dist = parallel_results["1"]["t_distributed_mean_s"]
    t1_tot = parallel_results["1"]["t_total_mean_s"]

    summary_rows: list[dict[str, Any]] = [
        {
            "config": "Secuencial (ref)",
            "replicas": 1,
            "t_exec_s": round(seq_t_proc_mean, 4),
            "t_total_s": round(seq_t_total_mean, 4),
            "speedup_vs_t1": round(t1_dist / seq_t_proc_mean, 4),
            "speedup_vs_seq": 1.0,
            "efficiency": 1.0,
            "throughput_per_s": round(args.count / seq_t_proc_mean, 2),
        }
    ]

    for p in (1, 2, 4):
        entry = parallel_results[str(p)]
        tp = entry["t_distributed_mean_s"]
        tp_tot = entry["t_total_mean_s"]
        sp = t1_dist / tp
        sp_seq = seq_t_proc_mean / tp
        ep = sp / p
        entry["speedup_vs_t1"] = round(sp, 4)
        entry["speedup_total_vs_t1"] = round(t1_tot / tp_tot, 4)
        entry["speedup_vs_seq"] = round(sp_seq, 4)
        entry["efficiency"] = round(ep, 4)

        summary_rows.append(
            {
                "config": f"K8s Workers P={p}",
                "replicas": p,
                "t_exec_s": tp,
                "t_total_s": tp_tot,
                "speedup_vs_t1": round(sp, 4),
                "speedup_vs_seq": round(sp_seq, 4),
                "efficiency": round(ep, 4),
                "throughput_per_s": entry["throughput_mean_per_s"],
            }
        )

    report = {
        "metadata": {
            "num_comprobantes": args.count,
            "chunk_size": args.chunk_size,
            "hash_rounds": args.rounds,
            "seed": args.seed,
            "runs_per_config": args.runs,
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        },
        "reference_consolidated": ref_consolidated,
        "sequential": {
            "t_generation_mean_s": round(statistics.mean(r["t_generation_s"] for r in seq_runs), 4),
            "t_processing_mean_s": round(seq_t_proc_mean, 4),
            "t_processing_stdev_s": round(
                statistics.stdev([r["t_processing_s"] for r in seq_runs]) if len(seq_runs) > 1 else 0.0, 4
            ),
            "t_total_mean_s": round(seq_t_total_mean, 4),
            "throughput_proc_mean_per_s": round(args.count / seq_t_proc_mean, 2),
        },
        "kubernetes_parallel": parallel_results,
        "summary_table": summary_rows,
    }

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    csv_path = args.out.with_name("benchmark_summary.csv")
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(summary_rows[0].keys()))
        writer.writeheader()
        writer.writerows(summary_rows)

    print("\n=== TABLA RESUMEN ===")
    for row in summary_rows:
        print(
            f"{row['config']:18s} | T_exec={row['t_exec_s']:7.3f}s | "
            f"S_p(T1/Tp)={row['speedup_vs_t1']:5.2f}x | E_p={row['efficiency']*100:5.1f}% | "
            f"Throughput={row['throughput_per_s']:8.1f} comp/s"
        )
    print(f"\nResultados guardados en {args.out} y {csv_path}")


if __name__ == "__main__":
    main()
