"""Generador determinístico de comprobantes XML/SOAP simulados para pruebas masivas."""

from __future__ import annotations

import argparse
from pathlib import Path
import random
from typing import Iterator

from src.config import AppConfig
from src.processor import (
    RUC_WEIGHTS,
    VALID_CURRENCIES,
    VALID_DOC_TYPES,
    VALID_RUC_PREFIXES,
    compute_hmac_signature,
)

DOC_PREFIX = {"FACTURA": "F001", "BOLETA": "B001", "NOTA_CREDITO": "NC01"}
EMISORES = [
    "DISTRIBUIDORA ANDINA SAC",
    "TECNOLOGIA PACIFICO SRL",
    "CORPORACION SOLAR EIRL",
    "SERVICIOS LOGISTICOS SUR SA",
    "IMPORTADORA DEL CENTRO SAC",
]
ITEMS_CATALOG = [
    ("SRV-CLOUD-01", "Suscripcion Nodo Kubernetes"),
    ("LIC-XML-02", "Validacion Comprobante SOAP"),
    ("HW-STR-03", "Almacenamiento NVMe Mensual"),
    ("SOP-ENT-04", "Soporte Operativo 24x7"),
    ("SEC-HSM-05", "Sellado Criptografico HSM"),
]


def _make_valid_ruc(rng: random.Random) -> str:
    prefix = rng.choice(VALID_RUC_PREFIXES)
    body = "".join(str(rng.randint(0, 9)) for _ in range(8))
    base10 = prefix + body
    total = sum(int(d) * w for d, w in zip(base10, RUC_WEIGHTS))
    rem = 11 - (total % 11)
    check = 0 if rem == 10 else (1 if rem == 11 else rem)
    return f"{base10}{check}"


def generate_comprobante_xml(
    index: int,
    seed: int,
    hmac_secret: str,
) -> str:
    """Genera un sobre XML/SOAP determinístico por índice y semilla."""
    rng = random.Random(f"{seed}:{index}")
    doc_type = rng.choice(VALID_DOC_TYPES)
    currency = rng.choices(VALID_CURRENCIES, weights=(70, 22, 8), k=1)[0]
    doc_id = f"{DOC_PREFIX[doc_type]}-{index + 1:08d}"

    day = (index % 28) + 1
    hour = (index // 28) % 24
    minute = (index * 7) % 60
    fecha = f"2026-12-{day:02d}T{hour:02d}:{minute:02d}:00-05:00"

    ruc_emisor = _make_valid_ruc(rng)
    razon_emisor = rng.choice(EMISORES)
    doc_receptor = f"20{rng.randint(100000000, 999999999)}"

    num_items = rng.randint(2, 4)
    chosen = rng.sample(ITEMS_CATALOG, k=num_items)

    items_xml: list[str] = []
    item_tokens: list[str] = []
    calc_sub = 0
    calc_igv = 0

    for code, desc in chosen:
        qty = rng.randint(1, 15)
        price = rng.randint(500, 45000)  # centavos
        gross = qty * price
        disc = rng.randint(0, max(0, gross // 10))
        afecto = rng.random() < 0.88
        line_sub = gross - disc
        line_igv = ((line_sub * 18) + 50) // 100 if afecto else 0
        calc_sub += line_sub
        calc_igv += line_igv

        item_tokens.append(f"{code}:{qty}:{price}:{disc}:{int(afecto)}")
        items_xml.append(
            f"<Item>"
            f"<Codigo>{code}</Codigo>"
            f"<Descripcion>{desc}</Descripcion>"
            f"<Cantidad>{qty}</Cantidad>"
            f"<PrecioUnitarioCentavos>{price}</PrecioUnitarioCentavos>"
            f"<DescuentoCentavos>{disc}</DescuentoCentavos>"
            f"<AfectoIGV>{'true' if afecto else 'false'}</AfectoIGV>"
            f"</Item>"
        )

    calc_tot = calc_sub + calc_igv
    canonical = (
        f"{doc_id}|{doc_type}|{fecha}|{currency}|{ruc_emisor}|{doc_receptor}|"
        f"{calc_sub}|{calc_igv}|{calc_tot}|" + ";".join(item_tokens)
    )
    firma = compute_hmac_signature(canonical, hmac_secret)

    # Inyección determinística de ~5% de comprobantes con anomalías controladas
    decl_tot = calc_tot
    if index > 0 and index % 41 == 0:
        # Firma alterada (~2.4%)
        firma = ("0" if firma[0] != "0" else "f") + firma[1:]
    elif index > 0 and index % 67 == 0:
        # Discrepancia aritmética en total declarado (~1.5%)
        decl_tot = calc_tot + 150
    elif index > 0 and index % 103 == 0:
        # RUC con dígito verificador inválido (~1.0%)
        bad_last = (int(ruc_emisor[-1]) + 1) % 10
        ruc_emisor = ruc_emisor[:-1] + str(bad_last)

    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">'
        "<soapenv:Header/>"
        "<soapenv:Body>"
        "<ComprobanteElectronico>"
        f"<Id>{doc_id}</Id>"
        f"<TipoDocumento>{doc_type}</TipoDocumento>"
        f"<FechaEmision>{fecha}</FechaEmision>"
        f"<Moneda>{currency}</Moneda>"
        f"<Emisor><RUC>{ruc_emisor}</RUC><RazonSocial>{razon_emisor}</RazonSocial></Emisor>"
        f"<Receptor><NumeroDoc>{doc_receptor}</NumeroDoc></Receptor>"
        f"<Detalle>{''.join(items_xml)}</Detalle>"
        "<TotalesDeclarados>"
        f"<SubtotalCentavos>{calc_sub}</SubtotalCentavos>"
        f"<IgvCentavos>{calc_igv}</IgvCentavos>"
        f"<TotalCentavos>{decl_tot}</TotalCentavos>"
        "</TotalesDeclarados>"
        "<Seguridad>"
        "<Algoritmo>HMAC-SHA256</Algoritmo>"
        f"<Firma>{firma}</Firma>"
        "</Seguridad>"
        "</ComprobanteElectronico>"
        "</soapenv:Body>"
        "</soapenv:Envelope>"
    )


def iter_chunks(
    num_comprobantes: int,
    chunk_size: int,
    seed: int,
    hmac_secret: str,
) -> Iterator[tuple[int, list[str]]]:
    """Genera e itera particiones (chunk_id, lista_xml) del lote completo."""
    chunk_id = 0
    for start in range(0, num_comprobantes, chunk_size):
        end = min(start + chunk_size, num_comprobantes)
        xmls = [
            generate_comprobante_xml(idx, seed, hmac_secret)
            for idx in range(start, end)
        ]
        yield chunk_id, xmls
        chunk_id += 1


def write_batch_jsonl(
    output_path: Path,
    num_comprobantes: int,
    seed: int,
    hmac_secret: str,
) -> None:
    """Exporta un lote completo de comprobantes XML/SOAP a un archivo JSONL (1 XML por línea)."""
    import json

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as fh:
        for idx in range(num_comprobantes):
            xml_str = generate_comprobante_xml(idx, seed, hmac_secret)
            fh.write(json.dumps({"index": idx, "xml": xml_str}) + "\n")


def main() -> None:
    cfg = AppConfig.from_env()
    parser = argparse.ArgumentParser(
        description="Generador determinístico de comprobantes XML/SOAP simulados."
    )
    parser.add_argument("--count", type=int, default=20000, help="Número de comprobantes")
    parser.add_argument("--seed", type=int, default=cfg.default_seed, help="Semilla PRNG")
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/comprobantes_20000.jsonl"),
        help="Archivo de salida (.jsonl)",
    )
    args = parser.parse_args()

    write_batch_jsonl(args.output, args.count, args.seed, cfg.hmac_secret)
    print(f"Generados {args.count} comprobantes XML/SOAP en {args.output} (seed={args.seed})")


if __name__ == "__main__":
    main()
