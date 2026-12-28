"""Generador de gráficos comparativos de desempeño y balanceo de carga (Matplotlib)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


def generate_all_charts(results_path: Path, out_dir: Path) -> None:
    data = json.loads(results_path.read_text(encoding="utf-8"))
    out_dir.mkdir(parents=True, exist_ok=True)

    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "font.size": 10,
        "axes.titlesize": 11.5,
        "axes.titleweight": "bold",
        "axes.edgecolor": "#cbd5e1",
        "axes.linewidth": 0.9,
        "grid.color": "#e2e8f0",
        "grid.linestyle": "--",
        "grid.linewidth": 0.7,
    })

    seq = data["sequential"]
    k8s = data["kubernetes_parallel"]
    meta = data["metadata"]

    labels = ["Secuencial\n(Ref. 1 hilo)", "K8s\nP = 1", "K8s\nP = 2", "K8s\nP = 4"]
    t_means = [
        seq["t_processing_mean_s"],
        k8s["1"]["t_distributed_mean_s"],
        k8s["2"]["t_distributed_mean_s"],
        k8s["4"]["t_distributed_mean_s"],
    ]
    t_stds = [
        seq["t_processing_stdev_s"],
        k8s["1"]["t_distributed_stdev_s"],
        k8s["2"]["t_distributed_stdev_s"],
        k8s["4"]["t_distributed_stdev_s"],
    ]
    throughputs = [
        seq["throughput_proc_mean_per_s"],
        k8s["1"]["throughput_mean_per_s"],
        k8s["2"]["throughput_mean_per_s"],
        k8s["4"]["throughput_mean_per_s"],
    ]

    p_vals = np.array([1, 2, 4])
    speedups = np.array([k8s[str(p)]["speedup_vs_t1"] for p in (1, 2, 4)])
    efficiencies = np.array([k8s[str(p)]["efficiency"] * 100.0 for p in (1, 2, 4)])

    # --- FIGURA 1: Tiempo de Ejecución & Speedup/Eficiencia ---
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.3), dpi=220)
    colors = ["#64748b", "#2563eb", "#0ea5e9", "#10b981"]

    bars = ax1.bar(
        labels,
        t_means,
        yerr=t_stds,
        capsize=4,
        color=colors,
        width=0.56,
        edgecolor="#1e293b",
        linewidth=0.6,
        zorder=3,
    )
    ax1.set_title(f"Tiempo de Ejecución ({meta['num_comprobantes']:,} comprobantes)")
    ax1.set_ylabel("Tiempo (segundos)")
    ax1.grid(axis="y", zorder=0)
    ax1.set_ylim(0, max(t_means) * 1.18)
    for bar, val, std in zip(bars, t_means, t_stds):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            val + std + max(t_means) * 0.025,
            f"{val:.2f} s",
            ha="center",
            va="bottom",
            fontsize=9.5,
            fontweight="bold",
            color="#0f172a",
        )

    # Panel derecho: Speedup real vs ideal + etiqueta de Eficiencia
    ax2.plot(
        p_vals,
        p_vals,
        linestyle="--",
        color="#94a3b8",
        linewidth=1.8,
        marker="o",
        markersize=5,
        label="Speedup Ideal ($S_p = P$)",
        zorder=2,
    )
    ax2.plot(
        p_vals,
        speedups,
        color="#2563eb",
        linewidth=2.4,
        marker="s",
        markersize=7,
        label="Speedup Medido ($S_p = T_1 / T_p$)",
        zorder=4,
    )
    for p, sp, eff in zip(p_vals, speedups, efficiencies):
        offset_y = -32 if p in (2, 4) else 14
        ax2.annotate(
            f"{sp:.2f}x\n(E={eff:.1f}%)",
            xy=(p, sp),
            xytext=(0, offset_y),
            textcoords="offset points",
            ha="center",
            fontsize=8.8,
            fontweight="bold",
            color="#1e3a8a",
            bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#bfdbfe", lw=0.7),
        )

    ax2.set_title("Escalabilidad: Speedup ($S_p$) y Eficiencia ($E_p$)")
    ax2.set_xlabel("Número de Réplicas Worker ($P$)")
    ax2.set_ylabel("Speedup ($S_p = T_1 / T_p$)")
    ax2.set_xticks([1, 2, 4])
    ax2.set_xlim(0.7, 4.35)
    ax2.set_ylim(0.5, 4.55)
    ax2.grid(True, zorder=0)
    ax2.legend(loc="upper left", frameon=True, fontsize=8.8)

    fig.tight_layout(pad=1.6)
    fig.savefig(out_dir / "perf_scaling.png", dpi=220)
    plt.close(fig)

    # --- FIGURA 2: Throughput & Balanceo de Carga (P=4) ---
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.1), dpi=220)

    bars_t = ax1.bar(
        labels,
        throughputs,
        color=colors,
        width=0.56,
        edgecolor="#1e293b",
        linewidth=0.6,
        zorder=3,
    )
    ax1.set_title("Throughput Comparativo (comprobantes/s)")
    ax1.set_ylabel("Comprobantes / segundo")
    ax1.grid(axis="y", zorder=0)
    ax1.set_ylim(0, max(throughputs) * 1.18)
    for bar, val in zip(bars_t, throughputs):
        ax1.text(
            bar.get_x() + bar.get_width() / 2,
            val + max(throughputs) * 0.025,
            f"{val:,.0f}/s",
            ha="center",
            va="bottom",
            fontsize=9.2,
            fontweight="bold",
            color="#0f172a",
        )

    # Balanceo de carga en P=4
    wc4 = k8s["4"]["sample_worker_chunks"]
    total_chunks = sum(wc4.values())
    ideal_chunks = total_chunks / max(1, len(wc4))
    pod_names = [f"Pod {i+1}\n(...{name[-5:]})" for i, name in enumerate(wc4.keys())]
    chunk_counts = list(wc4.values())

    bars_w = ax2.bar(
        pod_names,
        chunk_counts,
        color="#0ea5e9",
        width=0.52,
        edgecolor="#0c4a6e",
        linewidth=0.6,
        zorder=3,
    )
    ax2.axhline(
        ideal_chunks,
        color="#ef4444",
        linestyle="--",
        linewidth=1.5,
        label=f"Distribución Ideal ({ideal_chunks:.1f} chunks/pod)",
        zorder=4,
    )
    ax2.set_title("Balanceo de Carga Dinámico en P = 4 (prefetch=1)")
    ax2.set_ylabel("Chunks Procesados (de 100 XML c/u)")
    ax2.grid(axis="y", zorder=0)
    ax2.set_ylim(0, max(chunk_counts + [ideal_chunks]) * 1.30)
    ax2.legend(loc="upper right", fontsize=8.5)
    for bar, val in zip(bars_w, chunk_counts):
        ax2.text(
            bar.get_x() + bar.get_width() / 2,
            val + max(chunk_counts) * 0.025,
            f"{val}\n({val * meta['chunk_size']:,} XML)",
            ha="center",
            va="bottom",
            fontsize=8.2,
            fontweight="bold",
            color="#0f172a",
        )

    fig.tight_layout(pad=1.6)
    fig.savefig(out_dir / "throughput_loadbalance.png", dpi=220)
    plt.close(fig)
    print(f"Gráficos generados en {out_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generar gráficos de desempeño")
    parser.add_argument(
        "--results",
        type=Path,
        default=Path("results/benchmark_results.json"),
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("docs/charts"),
    )
    args = parser.parse_args()
    generate_all_charts(args.results, args.out_dir)


if __name__ == "__main__":
    main()
