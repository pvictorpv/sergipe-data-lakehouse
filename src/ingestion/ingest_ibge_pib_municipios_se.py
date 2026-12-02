"""Ingestão da camada Bronze de Economia — PIB dos Municípios (IBGE / Tabela SIDRA 5938).

Consulta o último exercício oficial disponível (2023) para os 75 municípios de Sergipe:
- Variável 37: Produto Interno Bruto a preços correntes (Mil Reais)
- Variável 543: Impostos, líquidos de subsídios, sobre produtos (Mil Reais)
- Variável 513: Valor adicionado bruto da agropecuária (Mil Reais)
- Variável 517: Valor adicionado bruto da indústria (Mil Reais)
- Variável 6575: Valor adicionado bruto dos serviços, exclusive adm. pública (Mil Reais)
- Variável 525: Valor adicionado bruto da administração, defesa, educação e saúde públicas (Mil Reais)

Salva em data/bronze/ibge_pib_municipios_se.parquet com linhagem, retry/backoff e escrita atômica.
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

SOURCE_URL = (
    "https://servicodados.ibge.gov.br/api/v3/agregados/5938/"
    "periodos/2021|2022|2023/variaveis/37|543|513|517|6575|525?localidades=N6[N3[28]]"
)
PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_PATH = PROJECT_ROOT / "data" / "bronze" / "ibge_pib_municipios_se.parquet"

CONNECT_TIMEOUT_SECONDS = 5
READ_TIMEOUT_SECONDS = 30
MAX_RETRIES = 3
BACKOFF_FACTOR = 1.0

BRONZE_SCHEMA = pa.schema(
    [
        ("codigo_ibge", pa.int64()),
        ("localidade_nome_raw", pa.string()),
        ("variavel_id", pa.int64()),
        ("variavel_nome", pa.string()),
        ("unidade", pa.string()),
        ("periodo", pa.string()),
        ("valor_raw", pa.string()),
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
            "User-Agent": "sergipe-data-lakehouse/0.3 (ibge-pib-municipios-ingestion)",
        }
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def fetch_pib_municipios_se(url: str = SOURCE_URL) -> list[dict[str, Any]]:
    logger.info("Consultando API de Agregados IBGE (PIB Municípios 2023): %s", url)
    with build_http_session() as session:
        response = session.get(
            url,
            timeout=(CONNECT_TIMEOUT_SECONDS, READ_TIMEOUT_SECONDS),
        )
        response.raise_for_status()
        payload = response.json()

    if not isinstance(payload, list) or not payload:
        raise ValueError("Resposta inesperada da API do IBGE (Tabela 5938): lista vazia ou inválida.")

    logger.info("Total de variáveis de PIB retornadas pela API: %d", len(payload))
    return payload


def parse_records(
    payload: list[dict[str, Any]],
    ingested_at_utc: datetime,
    source_url: str,
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []

    for var_block in payload:
        var_id = int(var_block["id"])
        var_nome = var_block.get("variavel")
        unidade = var_block.get("unidade")

        for resultado in var_block.get("resultados") or []:
            for serie_item in resultado.get("series") or []:
                localidade = serie_item.get("localidade") or {}
                codigo_ibge = int(localidade["id"])
                localidade_nome = localidade.get("nome")
                serie_dict = serie_item.get("serie") or {}

                for periodo, valor in serie_dict.items():
                    raw_entry = {
                        "variavel_id": var_block.get("id"),
                        "variavel": var_nome,
                        "unidade": unidade,
                        "localidade": localidade,
                        "periodo": periodo,
                        "valor": valor,
                    }
                    records.append(
                        {
                            "codigo_ibge": codigo_ibge,
                            "localidade_nome_raw": localidade_nome,
                            "variavel_id": var_id,
                            "variavel_nome": var_nome,
                            "unidade": unidade,
                            "periodo": str(periodo),
                            "valor_raw": None if valor is None else str(valor),
                            "_raw_json": json.dumps(raw_entry, ensure_ascii=False, sort_keys=True),
                            "_ingested_at_utc": ingested_at_utc,
                            "_source_url": source_url,
                        }
                    )

    if not records:
        raise ValueError("Nenhum registro extraído da tabela 5938 do IBGE.")

    records.sort(key=lambda r: (r["codigo_ibge"], r["variavel_id"], r["periodo"]))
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

    logger.info("Arquivo Bronze gravado com sucesso: %s (%d linhas)", output_path, table.num_rows)


def run() -> None:
    ingested_at_utc = datetime.now(timezone.utc)
    payload = fetch_pib_municipios_se(SOURCE_URL)
    records = parse_records(payload, ingested_at_utc=ingested_at_utc, source_url=SOURCE_URL)
    write_parquet_atomic(records, OUTPUT_PATH)


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logger.exception("Falha na ingestão de PIB dos Municípios (Sergipe): %s", exc)
        sys.exit(1)
