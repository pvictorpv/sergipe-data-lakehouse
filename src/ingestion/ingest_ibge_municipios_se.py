"""Ingestão da tabela-mãe de municípios de Sergipe (UF 28) via API do IBGE.

Salva os dados na camada Bronze em formato Apache Parquet com:
- Metadados de linhagem (_ingested_at_utc, _source_url) e payload bruto (_raw_json).
- Resiliência de rede (timeout explícito e retry com backoff exponencial).
- Idempotência garantida por ordenação determinística e escrita atômica.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

SOURCE_URL = "https://servicodados.ibge.gov.br/api/v1/localidades/estados/28/municipios"
PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = PROJECT_ROOT / "data" / "bronze" / "ibge_municipios_se.parquet"

CONNECT_TIMEOUT_SECONDS = 5
READ_TIMEOUT_SECONDS = 20
MAX_RETRIES = 3
BACKOFF_FACTOR = 1.0

BRONZE_SCHEMA = pa.schema(
    [
        ("codigo_ibge", pa.int64()),
        ("nome", pa.string()),
        ("uf_id", pa.int64()),
        ("uf_sigla", pa.string()),
        ("uf_nome", pa.string()),
        ("regiao_id", pa.int64()),
        ("regiao_sigla", pa.string()),
        ("regiao_nome", pa.string()),
        ("mesorregiao_id", pa.int64()),
        ("mesorregiao_nome", pa.string()),
        ("microrregiao_id", pa.int64()),
        ("microrregiao_nome", pa.string()),
        ("regiao_intermediaria_id", pa.int64()),
        ("regiao_intermediaria_nome", pa.string()),
        ("regiao_imediata_id", pa.int64()),
        ("regiao_imediata_nome", pa.string()),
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
    """Cria uma sessão HTTP com política de retry e backoff exponencial."""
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
            "User-Agent": "sergipe-data-lakehouse/0.1 (ibge-localidades-ingestion)",
        }
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def fetch_municipios_se(url: str = SOURCE_URL) -> list[dict[str, Any]]:
    """Busca a lista de municípios de Sergipe na API de Localidades do IBGE."""
    logger.info("Consultando API do IBGE: %s", url)
    with build_http_session() as session:
        response = session.get(
            url,
            timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS),
        )
        response.raise_for_status()
        payload = response.json()

    if not isinstance(payload, list) or not payload:
        raise ValueError("Resposta inesperada da API do IBGE: lista vazia ou formato inválido.")

    logger.info("Total de registros recebidos da API: %d", len(payload))
    return payload


def parse_records(
    payload: list[dict[str, Any]],
    ingested_at_utc: datetime,
    source_url: str,
) -> list[dict[str, Any]]:
    """Extrai campos estruturados e anexa metadados de linhagem para a camada Bronze."""
    records: list[dict[str, Any]] = []

    for item in payload:
        microrregiao = item.get("microrregiao") or {}
        mesorregiao = microrregiao.get("mesorregiao") or {}
        regiao_imediata = item.get("regiao-imediata") or {}
        regiao_intermediaria = regiao_imediata.get("regiao-intermediaria") or {}
        uf = mesorregiao.get("UF") or regiao_intermediaria.get("UF") or {}
        regiao = uf.get("regiao") or {}

        records.append(
            {
                "codigo_ibge": item.get("id"),
                "nome": item.get("nome"),
                "uf_id": uf.get("id"),
                "uf_sigla": uf.get("sigla"),
                "uf_nome": uf.get("nome"),
                "regiao_id": regiao.get("id"),
                "regiao_sigla": regiao.get("sigla"),
                "regiao_nome": regiao.get("nome"),
                "mesorregiao_id": mesorregiao.get("id"),
                "mesorregiao_nome": mesorregiao.get("nome"),
                "microrregiao_id": microrregiao.get("id"),
                "microrregiao_nome": microrregiao.get("nome"),
                "regiao_intermediaria_id": regiao_intermediaria.get("id"),
                "regiao_intermediaria_nome": regiao_intermediaria.get("nome"),
                "regiao_imediata_id": regiao_imediata.get("id"),
                "regiao_imediata_nome": regiao_imediata.get("nome"),
                "_raw_json": json.dumps(item, ensure_ascii=False, sort_keys=True),
                "_ingested_at_utc": ingested_at_utc,
                "_source_url": source_url,
            }
        )

    # Ordenação determinística garante saídas reproduzíveis e idempotentes.
    records.sort(key=lambda row: (row["codigo_ibge"] is None, row["codigo_ibge"]))
    return records


def write_parquet_atomic(records: list[dict[str, Any]], output_path: Path) -> None:
    """Grava o arquivo Parquet de forma atômica para preservar idempotência."""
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

    logger.info("Arquivo Bronze gravado com sucesso: %s (%d linhas)", output_path, table.num_rows)


def run() -> None:
    ingested_at_utc = datetime.now(timezone.utc)
    payload = fetch_municipios_se(SOURCE_URL)
    records = parse_records(payload, ingested_at_utc=ingested_at_utc, source_url=SOURCE_URL)
    write_parquet_atomic(records, OUTPUT_PATH)


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logger.exception("Falha na ingestão dos municípios de Sergipe: %s", exc)
        sys.exit(1)
