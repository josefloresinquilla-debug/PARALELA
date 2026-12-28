"""Pruebas unitarias de correctitud, invarianza al orden y deduplicación idempotente."""

import random
import unittest

from src.config import AppConfig
from src.generator import generate_comprobante_xml
from src.processor import (
    create_empty_accumulator,
    finalize_consolidated,
    merge_partial_results,
    process_chunk,
    validate_ruc,
)
from src.sequential import run_sequential


class TestXMLProcessorAndReduction(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = AppConfig.from_env()

    def test_validate_ruc_modulo11(self) -> None:
        xml0 = generate_comprobante_xml(0, seed=42, hmac_secret=self.cfg.hmac_secret)
        start = xml0.index("<RUC>") + 5
        end = xml0.index("</RUC>")
        ruc = xml0[start:end]
        self.assertTrue(validate_ruc(ruc))
        bad_ruc = ruc[:-1] + str((int(ruc[-1]) + 1) % 10)
        self.assertFalse(validate_ruc(bad_ruc))

    def test_order_independent_and_chunk_invariant_reduction(self) -> None:
        n = 300
        seq_res = run_sequential(
            num_comprobantes=n,
            seed=42,
            hash_rounds=20,
            hmac_secret=self.cfg.hmac_secret,
            chunk_size=100,
        )["consolidated"]

        # Dividir en chunks heterogéneos y reducir en orden aleatorio
        xmls = [generate_comprobante_xml(i, 42, self.cfg.hmac_secret) for i in range(n)]
        chunks = [xmls[i : i + 17] for i in range(0, n, 17)]
        partials = [process_chunk(c, self.cfg.hmac_secret, 20) for c in chunks]
        random.Random(99).shuffle(partials)

        acc = create_empty_accumulator()
        for p in partials:
            merge_partial_results(acc, p)
        par_res = finalize_consolidated(acc)

        self.assertEqual(seq_res, par_res)
        self.assertEqual(seq_res["num_comprobantes"], n)
        self.assertGreater(seq_res["invalid_count"], 0)
        self.assertGreater(seq_res["valid_count"], 0)

    def test_idempotent_deduplication_matches_sequential(self) -> None:
        n = 250
        seq_res = run_sequential(
            num_comprobantes=n,
            seed=7,
            hash_rounds=10,
            hmac_secret=self.cfg.hmac_secret,
            chunk_size=50,
        )["consolidated"]

        xmls = [generate_comprobante_xml(i, 7, self.cfg.hmac_secret) for i in range(n)]
        chunks = [(cid, xmls[s : s + 50]) for cid, s in enumerate(range(0, n, 50))]

        # Simular reentrega duplicada de chunks 1 y 3 tras caída de un Pod Worker
        deliveries = list(chunks) + [chunks[1], chunks[3], chunks[1]]
        seen: set[int] = set()
        acc = create_empty_accumulator()
        duplicates = 0

        for cid, chunk_xmls in deliveries:
            if cid in seen:
                duplicates += 1
                continue
            seen.add(cid)
            merge_partial_results(acc, process_chunk(chunk_xmls, self.cfg.hmac_secret, 10))

        dedup_res = finalize_consolidated(acc)
        self.assertEqual(duplicates, 3)
        self.assertEqual(seq_res, dedup_res)


if __name__ == "__main__":
    unittest.main()
