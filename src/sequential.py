"""Versión secuencial de referencia para procesamiento de comprobantes XML/SOAP."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import time
from typing import Any

from src.config import AppConfig
from src.generator import generate_comprobante_xml
from src.processor import (
    create_empty_accumulator,
    finalize_consolidated,
    merge_partial_results,
    process_chunk,
)


def load_xml_from_jsonl(path: Path) -> list[str]:
    xmls: list[str] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            xmls.append(row["xml"])
    return xmls


def run_sequential(
    num_comprobantes: int,
    seed: int,
    hash_rounds: int,
    hmac_secret: str,
    chunk_size: int = 100,
    input_path: Path | None = None,
) -> dict[str, Any]:
    """Ejecuta el procesamiento secuencial completo y retorna métricas y resultado consolidado."""
    t_gen_start = time.perf_counter()
    if input_path is not None:
        xml_docs = load_xml_from_jsonl(input_path)
        num_comprobantes = len(xml_docs)
    else:
        xml_docs = [
            generate_comprobante_xml(i, seed, hmac_secret)
            for i in range(num_comprobantes)
        ]
    t_gen_end = time.perf_counter()

    t_proc_start = time.perf_counter()
    acc = create_empty_accumulator()
    for start in range(0, num_comprobantes, chunk_size):
        chunk = xml_docs[start : start + chunk_size]
        partial = process_chunk(chunk, hmac_secret, hash_rounds)
        merge_partial_results(acc, partial)
    consolidated = finalize_consolidated(acc)
    t_proc_end = time.perf_counter()

    t_generation = t_gen_end - t_gen_start
    t_processing = t_proc_end - t_proc_start
    t_total = t_generation + t_processing
    throughput_proc = num_comprobantes / t_processing if t_processing > 0 else 0.0
    throughput_total = num_comprobantes / t_total if t_total > 0 else 0.0

    return {
        "mode": "sequential",
        "num_comprobantes": num_comprobantes,
        "seed": seed,
        "hash_rounds": hash_rounds,
        "chunk_size": chunk_size,
        "t_generation_s": round(t_generation, 6),
        "t_processing_s": round(t_processing, 6),
        "t_total_s": round(t_total, 6),
        "throughput_proc_per_s": round(throughput_proc, 2),
        "throughput_total_per_s": round(throughput_total, 2),
        "consolidated": consolidated,
    }


def main() -> None:
    cfg = AppConfig.from_env()
    parser = argparse.ArgumentParser(
        description="Procesador secuencial de referencia de comprobantes XML/SOAP."
    )
    parser.add_argument("--count", type=int, default=20000, help="Cantidad de comprobantes")
    parser.add_argument("--seed", type=int, default=cfg.default_seed, help="Semilla PRNG")
    parser.add_argument(
        "--rounds",
        type=int,
        default=cfg.default_hash_rounds,
        help="Rondas SHA-256 de sellado",
    )
    parser.add_argument("--chunk-size", type=int, default=cfg.default_chunk_size)
    parser.add_argument("--input", type=Path, default=None, help="Archivo JSONL de entrada")
    parser.add_argument("--output", type=Path, default=None, help="Archivo JSON de salida")
    args = parser.parse_args()

    result = run_sequential(
        num_comprobantes=args.count,
        seed=args.seed,
        hash_rounds=args.rounds,
        hmac_secret=cfg.hmac_secret,
        chunk_size=args.chunk_size,
        input_path=args.input,
    )

    output_str = json.dumps(result, indent=2, ensure_ascii=False)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(output_str, encoding="utf-8")
    print(output_str)


if __name__ == "__main__":
    main()
