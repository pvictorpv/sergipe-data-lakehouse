"""Ingestão paginada da camada Bronze de Saúde Pública — CNES/DataSUS (Sergipe, UF 28).

Consome a API oficial de Dados Abertos do Ministério da Saúde (DEMAS/CNES):
    GET https://apidadosabertos.saude.gov.br/cnes/estabelecimentos?codigo_uf=28&status=1

Características de Engenharia:
- Paginação iterativa por row offset (limit=20, teto imposto pela API do Ministério da Saúde).
- Timeout explícito, retry com backoff exponencial para falhas 429/5xx e controle gentil de taxa.
- Preserva o código IBGE bruto de 6 dígitos (codigo_municipio_raw) e payload completo (_raw_json).
- Metadados de linhagem (_ingested_at_utc, _source_url), deduplicação por codigo_cnes e escrita atômica.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://apidadosabertos.saude.gov.br/cnes/estabelecimentos"
UF_SERGIPE = 28
STATUS_ATIVO = 1
PAGE_SIZE = 20
MAX_PAGES = 1000
RATE_LIMIT_SLEEP_SECONDS = 0.05

CONNECT_TIMEOUT_SECONDS = 5
READ_TIMEOUT_SECONDS = 30
MAX_RETRIES = 4
BACKOFF_FACTOR = 1.0

PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = PROJECT_ROOT / "data" / "bronze" / "datasus_cnes_estabelecimentos_se.parquet"

BRONZE_SCHEMA = pa.schema(
    [
        ("codigo_cnes", pa.int64()),
        ("codigo_uf", pa.int64()),
        ("codigo_municipio_raw", pa.int64()),
        ("nome_fantasia", pa.string()),
        ("nome_razao_social", pa.string()),
        ("codigo_tipo_unidade", pa.int64()),
        ("tipo_gestao", pa.string()),
        ("descricao_esfera_administrativa", pa.string()),
        ("estabelecimento_faz_atendimento_ambulatorial_sus", pa.string()),
        ("estabelecimento_possui_atendimento_hospitalar", pa.int64()),
        ("estabelecimento_possui_centro_cirurgico", pa.int64()),
        ("latitude", pa.float64()),
        ("longitude", pa.float64()),
        ("data_atualizacao", pa.string()),
        ("codigo_motivo_desabilitacao", pa.string()),
        ("_raw_json", pa.string()),
        ("_ingested_at_utc", pa.timestamp("us", tz="UTC")),
        ("_source_url", pa.string()),
    ]
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def build_http_session() -> requests.Session:
    """Cria sessão HTTP resiliente com retry e backoff exponencial."""
    retry_strategy = Retry(
        total=MAX_RETRIES,
        connect=MAX_RETRIES,
        read=MAX_RETRIES,
        status=MAX_RETRIES,
        backoff_factor=BACKOFF_FACTOR,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)

    session = requests.Session()
    session.headers.update(
        {
            "Accept": "application/json",
            "User-Agent": "sergipe-data-lakehouse/0.4 (datasus-cnes-ingestion)",
        }
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _to_int_or_none(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _to_float_or_none(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def fetch_all_estabelecimentos_se() -> list[dict[str, Any]]:
    """Percorre todas as páginas da API CNES para estabelecimentos ativos em Sergipe."""
    estabelecimentos: list[dict[str, Any]] = []
    offset = 0
    page = 0

    logger.info(
        "Iniciando ingestão paginada CNES/DataSUS (UF=%d, status=%d, limit=%d)",
        UF_SERGIPE,
        STATUS_ATIVO,
        PAGE_SIZE,
    )

    with build_http_session() as session:
        while page < MAX_PAGES:
            params = {
                "codigo_uf": UF_SERGIPE,
                "status": STATUS_ATIVO,
                "limit": PAGE_SIZE,
                "offset": offset,
            }
            response = session.get(
                BASE_URL,
                params=params,
                timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS),
            )
            response.raise_for_status()
            payload = response.json()

            batch = payload.get("estabelecimentos") if isinstance(payload, dict) else None
            if not batch:
                logger.info(
                    "Paginação concluída na página %d (offset=%d). Total bruto coletado: %d",
                    page,
                    offset,
                    len(estabelecimentos),
                )
                break

            estabelecimentos.extend(batch)
            page += 1
            offset += len(batch)

            if page % 25 == 0:
                logger.info(
                    "Progresso CNES: %d páginas lidas (%d registros acumulados)...",
                    page,
                    len(estabelecimentos),
                )

            if len(batch) < PAGE_SIZE:
                logger.info(
                    "Última página parcial (%d itens) na página %d. Total bruto coletado: %d",
                    len(batch),
                    page,
                    len(estabelecimentos),
                )
                break

            time.sleep(RATE_LIMIT_SLEEP_SECONDS)
        else:
            raise RuntimeError(
                f"Limite de segurança MAX_PAGES ({MAX_PAGES}) atingido antes do fim da paginação."
            )

    if not estabelecimentos:
        raise ValueError("Nenhum estabelecimento retornado pela API CNES/DataSUS para Sergipe.")

    return estabelecimentos


def parse_records(
    raw_items: list[dict[str, Any]],
    ingested_at_utc: datetime,
    source_url: str,
) -> list[dict[str, Any]]:
    """Normaliza campos mínimos da Bronze mantendo payload bruto e deduplicando por codigo_cnes."""
    dedup_by_cnes: dict[int, dict[str, Any]] = {}

    for item in raw_items:
        codigo_cnes = _to_int_or_none(item.get("codigo_cnes"))
        if codigo_cnes is None:
            continue

        motivo = item.get("codigo_motivo_desabilitacao_estabelecimento")
        dedup_by_cnes[codigo_cnes] = {
            "codigo_cnes": codigo_cnes,
            "codigo_uf": _to_int_or_none(item.get("codigo_uf")),
            "codigo_municipio_raw": _to_int_or_none(item.get("codigo_municipio")),
            "nome_fantasia": item.get("nome_fantasia"),
            "nome_razao_social": item.get("nome_razao_social"),
            "codigo_tipo_unidade": _to_int_or_none(item.get("codigo_tipo_unidade")),
            "tipo_gestao": item.get("tipo_gestao"),
            "descricao_esfera_administrativa": item.get("descricao_esfera_administrativa"),
            "estabelecimento_faz_atendimento_ambulatorial_sus": item.get(
                "estabelecimento_faz_atendimento_ambulatorial_sus"
            ),
            "estabelecimento_possui_atendimento_hospitalar": _to_int_or_none(
                item.get("estabelecimento_possui_atendimento_hospitalar")
            ),
            "estabelecimento_possui_centro_cirurgico": _to_int_or_none(
                item.get("estabelecimento_possui_centro_cirurgico")
            ),
            "latitude": _to_float_or_none(item.get("latitude_estabelecimento_decimo_grau")),
            "longitude": _to_float_or_none(item.get("longitude_estabelecimento_decimo_grau")),
            "data_atualizacao": item.get("data_atualizacao"),
            "codigo_motivo_desabilitacao": None if motivo is None else str(motivo),
            "_raw_json": json.dumps(item, ensure_ascii=False, sort_keys=True),
            "_ingested_at_utc": ingested_at_utc,
            "_source_url": source_url,
        }

    records = list(dedup_by_cnes.values())
    records.sort(key=lambda r: (r["codigo_municipio_raw"] or 0, r["codigo_cnes"]))
    logger.info("Total de estabelecimentos únicos (por codigo_cnes): %d", len(records))
    return records


def write_parquet_atomic(records: list[dict[str, Any]], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output_path.with_suffix(output_path.suffix + ".tmp")

    table = pa.Table.from_pylist(records, schema=BRONZE_SCHEMA)
    try:
        pq.write_table(table, temp_path, compression="snappy")
        os.replace(temp_path, output_path)
    except Exception:
        if temp_path.exists():
            temp_path.unlink(missing_ok=True)
        raise

    logger.info("Arquivo Bronze CNES gravado com sucesso: %s (%d linhas)", output_path, table.num_rows)


def run() -> None:
    ingested_at_utc = datetime.now(timezone.utc)
    source_url = f"{BASE_URL}?codigo_uf={UF_SERGIPE}&status={STATUS_ATIVO}"
    raw_items = fetch_all_estabelecimentos_se()
    records = parse_records(raw_items, ingested_at_utc=ingested_at_utc, source_url=source_url)
    write_parquet_atomic(records, OUTPUT_PATH)


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logger.exception("Falha na ingestão CNES/DataSUS (Sergipe): %s", exc)
        sys.exit(1)
