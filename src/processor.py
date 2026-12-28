"""Procesador determinístico y exacto de comprobantes XML/SOAP y funciones de reducción."""

from __future__ import annotations

import hashlib
import hmac
from typing import Any
import xml.etree.ElementTree as ET

VALID_CURRENCIES = ("PEN", "USD", "EUR")
VALID_DOC_TYPES = ("FACTURA", "BOLETA", "NOTA_CREDITO")
VALID_RUC_PREFIXES = ("10", "15", "17", "20")
RUC_WEIGHTS = (5, 4, 3, 2, 7, 6, 5, 4, 3, 2)


def validate_ruc(ruc: str) -> bool:
    """Valida formato y dígito verificador Módulo-11 de un RUC de 11 dígitos."""
    if len(ruc) != 11 or not ruc.isdigit():
        return False
    if ruc[:2] not in VALID_RUC_PREFIXES:
        return False
    total = sum(int(d) * w for d, w in zip(ruc[:10], RUC_WEIGHTS))
    remainder = 11 - (total % 11)
    expected = 0 if remainder == 10 else (1 if remainder == 11 else remainder)
    return int(ruc[10]) == expected


def compute_hmac_signature(canonical_payload: str, secret: str) -> str:
    """Calcula la firma HMAC-SHA256 del contenido canónico del comprobante."""
    return hmac.new(
        secret.encode("utf-8"),
        canonical_payload.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def compute_audit_seal(canonical_payload: str, firma: str, rounds: int) -> str:
    """Ejecuta rondas iterativas SHA-256 para sellado criptográfico de auditoría."""
    digest = hashlib.sha256(f"{canonical_payload}|{firma}".encode("utf-8")).digest()
    for _ in range(max(1, rounds)):
        digest = hashlib.sha256(digest).digest()
    return digest.hex()


def _text(parent: ET.Element, tag: str) -> str:
    node = parent.find(tag)
    if node is None or node.text is None:
        raise ValueError(f"Missing tag: {tag}")
    return node.text.strip()


def process_comprobante_xml(
    xml_str: str,
    hmac_secret: str,
    hash_rounds: int,
) -> dict[str, Any]:
    """Valida un comprobante XML/SOAP y retorna métricas exactas y su hash de integridad."""
    error_code = "OK"
    valid = True
    doc_id = "UNKNOWN"
    doc_type = "UNKNOWN"
    currency = "PEN"
    calc_subtotal = 0
    calc_igv = 0
    calc_total = 0
    seal = ""

    try:
        root = ET.fromstring(xml_str)
        body = root.find("{http://schemas.xmlsoap.org/soap/envelope/}Body")
        if body is None:
            body = root.find("Body")
        if body is None:
            raise ValueError("Missing SOAP Body")

        comp = body.find("ComprobanteElectronico")
        if comp is None:
            raise ValueError("Missing ComprobanteElectronico")

        doc_id = _text(comp, "Id")
        doc_type = _text(comp, "TipoDocumento")
        fecha = _text(comp, "FechaEmision")
        currency = _text(comp, "Moneda")

        emisor = comp.find("Emisor")
        receptor = comp.find("Receptor")
        detalle = comp.find("Detalle")
        totales = comp.find("TotalesDeclarados")
        seguridad = comp.find("Seguridad")
        if None in (emisor, receptor, detalle, totales, seguridad):
            raise ValueError("Missing required composite block")

        ruc_emisor = _text(emisor, "RUC")
        doc_receptor = _text(receptor, "NumeroDoc")

        decl_sub = int(_text(totales, "SubtotalCentavos"))
        decl_igv = int(_text(totales, "IgvCentavos"))
        decl_tot = int(_text(totales, "TotalCentavos"))
        firma = _text(seguridad, "Firma")

        items = detalle.findall("Item")
        if not items:
            raise ValueError("Empty Detalle")

        item_tokens: list[str] = []
        for item in items:
            codigo = _text(item, "Codigo")
            cantidad = int(_text(item, "Cantidad"))
            precio = int(_text(item, "PrecioUnitarioCentavos"))
            descuento = int(_text(item, "DescuentoCentavos"))
            afecto_raw = _text(item, "AfectoIGV").lower()
            afecto = afecto_raw == "true"

            if cantidad <= 0 or precio <= 0 or descuento < 0:
                valid = False
                error_code = "SCHEMA_ERROR"

            gross = cantidad * precio
            if descuento > gross:
                valid = False
                error_code = "SCHEMA_ERROR"

            line_sub = gross - descuento
            line_igv = ((line_sub * 18) + 50) // 100 if afecto else 0
            calc_subtotal += line_sub
            calc_igv += line_igv
            item_tokens.append(f"{codigo}:{cantidad}:{precio}:{descuento}:{int(afecto)}")

        calc_total = calc_subtotal + calc_igv

        canonical = (
            f"{doc_id}|{doc_type}|{fecha}|{currency}|{ruc_emisor}|{doc_receptor}|"
            f"{calc_subtotal}|{calc_igv}|{calc_total}|" + ";".join(item_tokens)
        )
        seal = compute_audit_seal(canonical, firma, hash_rounds)

        if valid and (
            doc_type not in VALID_DOC_TYPES
            or currency not in VALID_CURRENCIES
            or not validate_ruc(ruc_emisor)
        ):
            valid = False
            error_code = "SCHEMA_ERROR"

        if valid and (
            calc_subtotal != decl_sub or calc_igv != decl_igv or calc_total != decl_tot
        ):
            valid = False
            error_code = "TOTAL_MISMATCH"

        if valid:
            expected_firma = compute_hmac_signature(canonical, hmac_secret)
            if not hmac.compare_digest(firma, expected_firma):
                valid = False
                error_code = "INVALID_SIGNATURE"

    except (ET.ParseError, ValueError):
        valid = False
        error_code = "XML_PARSE_ERROR"
        seal = compute_audit_seal(xml_str[:256], "ERR", hash_rounds)

    record_str = (
        f"{doc_id}|{int(valid)}|{error_code}|{doc_type}|{currency}|"
        f"{calc_subtotal if valid else 0}|{calc_igv if valid else 0}|"
        f"{calc_total if valid else 0}|{seal}"
    )
    record_digest = int.from_bytes(
        hashlib.sha256(record_str.encode("utf-8")).digest(), "big"
    )

    return {
        "valid": valid,
        "error_code": error_code,
        "doc_type": doc_type if doc_type in VALID_DOC_TYPES else "OTHER",
        "currency": currency if currency in VALID_CURRENCIES else "OTHER",
        "subtotal_centavos": calc_subtotal if valid else 0,
        "igv_centavos": calc_igv if valid else 0,
        "total_centavos": calc_total if valid else 0,
        "record_digest": record_digest,
    }


def create_empty_accumulator() -> dict[str, Any]:
    """Crea un acumulador vacío para reducción exacta (monedas en centavos enteros)."""
    return {
        "num_comprobantes": 0,
        "valid_count": 0,
        "invalid_count": 0,
        "error_breakdown": {
            "INVALID_SIGNATURE": 0,
            "TOTAL_MISMATCH": 0,
            "SCHEMA_ERROR": 0,
            "XML_PARSE_ERROR": 0,
        },
        "doc_type_counts": {k: 0 for k in VALID_DOC_TYPES},
        "totals_by_currency": {
            cur: {
                "valid_count": 0,
                "subtotal_centavos": 0,
                "igv_centavos": 0,
                "total_centavos": 0,
            }
            for cur in VALID_CURRENCIES
        },
        "grand_subtotal_centavos": 0,
        "grand_igv_centavos": 0,
        "grand_total_centavos": 0,
        "digest_xor": 0,
    }


def process_chunk(
    xml_list: list[str],
    hmac_secret: str,
    hash_rounds: int,
) -> dict[str, Any]:
    """Procesa un bloque de XMLs y produce un resultado parcial serializable para RabbitMQ."""
    acc = create_empty_accumulator()
    digest_xor = 0

    for xml_str in xml_list:
        res = process_comprobante_xml(xml_str, hmac_secret, hash_rounds)
        acc["num_comprobantes"] += 1
        digest_xor ^= res["record_digest"]

        dtype = res["doc_type"]
        if dtype in acc["doc_type_counts"]:
            acc["doc_type_counts"][dtype] += 1

        if res["valid"]:
            acc["valid_count"] += 1
            cur = res["currency"]
            sub = res["subtotal_centavos"]
            igv = res["igv_centavos"]
            tot = res["total_centavos"]
            if cur in acc["totals_by_currency"]:
                bucket = acc["totals_by_currency"][cur]
                bucket["valid_count"] += 1
                bucket["subtotal_centavos"] += sub
                bucket["igv_centavos"] += igv
                bucket["total_centavos"] += tot
            acc["grand_subtotal_centavos"] += sub
            acc["grand_igv_centavos"] += igv
            acc["grand_total_centavos"] += tot
        else:
            acc["invalid_count"] += 1
            ecode = res["error_code"]
            acc["error_breakdown"][ecode] = acc["error_breakdown"].get(ecode, 0) + 1

    acc["digest_xor_hex"] = f"{digest_xor:064x}"
    del acc["digest_xor"]
    return acc


def merge_partial_results(acc: dict[str, Any], partial: dict[str, Any]) -> None:
    """Combina atómicamente un resultado parcial en el acumulador global."""
    acc["num_comprobantes"] += partial["num_comprobantes"]
    acc["valid_count"] += partial["valid_count"]
    acc["invalid_count"] += partial["invalid_count"]

    for err_k, err_v in partial["error_breakdown"].items():
        acc["error_breakdown"][err_k] = acc["error_breakdown"].get(err_k, 0) + err_v

    for dt_k, dt_v in partial["doc_type_counts"].items():
        acc["doc_type_counts"][dt_k] = acc["doc_type_counts"].get(dt_k, 0) + dt_v

    for cur_k, cur_v in partial["totals_by_currency"].items():
        dst = acc["totals_by_currency"][cur_k]
        dst["valid_count"] += cur_v["valid_count"]
        dst["subtotal_centavos"] += cur_v["subtotal_centavos"]
        dst["igv_centavos"] += cur_v["igv_centavos"]
        dst["total_centavos"] += cur_v["total_centavos"]

    acc["grand_subtotal_centavos"] += partial["grand_subtotal_centavos"]
    acc["grand_igv_centavos"] += partial["grand_igv_centavos"]
    acc["grand_total_centavos"] += partial["grand_total_centavos"]

    xor_val = int(partial["digest_xor_hex"], 16)
    acc["digest_xor"] ^= xor_val


def _fmt_centavos(cents: int) -> str:
    return f"{cents // 100}.{cents % 100:02d}"


def finalize_consolidated(acc: dict[str, Any]) -> dict[str, Any]:
    """Genera el diccionario consolidado final con totales formateados y digest SHA-256."""
    xor_hex = f"{acc['digest_xor']:064x}"
    summary_seed = (
        f"{acc['num_comprobantes']}|{acc['valid_count']}|{acc['invalid_count']}|"
        f"{acc['grand_subtotal_centavos']}|{acc['grand_igv_centavos']}|"
        f"{acc['grand_total_centavos']}|{xor_hex}"
    )
    integrity_sha256 = hashlib.sha256(summary_seed.encode("utf-8")).hexdigest()

    totals_fmt = {}
    for cur in VALID_CURRENCIES:
        b = acc["totals_by_currency"][cur]
        totals_fmt[cur] = {
            "valid_count": b["valid_count"],
            "subtotal_centavos": b["subtotal_centavos"],
            "igv_centavos": b["igv_centavos"],
            "total_centavos": b["total_centavos"],
            "subtotal": _fmt_centavos(b["subtotal_centavos"]),
            "igv": _fmt_centavos(b["igv_centavos"]),
            "total": _fmt_centavos(b["total_centavos"]),
        }

    return {
        "num_comprobantes": acc["num_comprobantes"],
        "valid_count": acc["valid_count"],
        "invalid_count": acc["invalid_count"],
        "error_breakdown": dict(sorted(acc["error_breakdown"].items())),
        "doc_type_counts": dict(sorted(acc["doc_type_counts"].items())),
        "totals_by_currency": totals_fmt,
        "grand_subtotal_centavos": acc["grand_subtotal_centavos"],
        "grand_igv_centavos": acc["grand_igv_centavos"],
        "grand_total_centavos": acc["grand_total_centavos"],
        "grand_total": _fmt_centavos(acc["grand_total_centavos"]),
        "digest_xor_hex": xor_hex,
        "integrity_digest_sha256": integrity_sha256,
    }
