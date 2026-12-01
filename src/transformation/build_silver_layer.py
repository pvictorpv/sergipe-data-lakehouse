"""Construção da camada Silver dimensional usando DuckDB SQL.

Lê os Parquets brutos da Bronze e gera de forma atômica e idempotente:
1. data/silver/dim_municipios_se.parquet (Tabela Dimensão dos 75 municípios)
2. data/silver/fato_censo2022_demografia_se.parquet (Tabela Fato demográfica Censo 2022)
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_MUNICIPIOS = PROJECT_ROOT / "data" / "bronze" / "ibge_municipios_se.parquet"
BRONZE_CENSO2022 = PROJECT_ROOT / "data" / "bronze" / "ibge_censo2022_populacao_se.parquet"

SILVER_DIM_MUNICIPIOS = PROJECT_ROOT / "data" / "silver" / "dim_municipios_se.parquet"
SILVER_FATO_CENSO2022 = PROJECT_ROOT / "data" / "silver" / "fato_censo2022_demografia_se.parquet"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def _sql_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def _export_query_atomic(con: duckdb.DuckDBPyConnection, select_sql: str, output_path: Path) -> int:
    """Executa uma query SQL no DuckDB e grava o resultado Parquet atomicamente."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output_path.with_suffix(output_path.suffix + ".tmp")

    copy_sql = f"""
        COPY (
            {select_sql}
        ) TO '{_sql_path(temp_path)}'
        (FORMAT PARQUET, COMPRESSION SNAPPY)
    """
    try:
        con.execute(copy_sql)
        os.replace(temp_path, output_path)
    except Exception:
        if temp_path.exists():
            temp_path.unlink(missing_ok=True)
        raise

    row_count = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)", [str(output_path)]
    ).fetchone()[0]
    logger.info("Silver gravada com sucesso: %s (%d linhas)", output_path, row_count)
    return row_count


def build_dim_municipios(con: duckdb.DuckDBPyConnection) -> int:
    """Padroniza e deduplica a tabela-mãe de municípios de Sergipe."""
    if not BRONZE_MUNICIPIOS.exists():
        raise FileNotFoundError(f"Arquivo Bronze não encontrado: {BRONZE_MUNICIPIOS}")

    select_sql = f"""
        SELECT
            CAST(codigo_ibge AS BIGINT) AS codigo_ibge,
            TRIM(nome) AS nome,
            UPPER(strip_accents(TRIM(nome))) AS nome_normalizado,
            CAST(uf_id AS BIGINT) AS uf_id,
            UPPER(TRIM(uf_sigla)) AS uf_sigla,
            TRIM(uf_nome) AS uf_nome,
            CAST(regiao_id AS BIGINT) AS regiao_id,
            UPPER(TRIM(regiao_sigla)) AS regiao_sigla,
            TRIM(regiao_nome) AS regiao_nome,
            CAST(mesorregiao_id AS BIGINT) AS mesorregiao_id,
            TRIM(mesorregiao_nome) AS mesorregiao_nome,
            CAST(microrregiao_id AS BIGINT) AS microrregiao_id,
            TRIM(microrregiao_nome) AS microrregiao_nome,
            CAST(regiao_intermediaria_id AS BIGINT) AS regiao_intermediaria_id,
            TRIM(regiao_intermediaria_nome) AS regiao_intermediaria_nome,
            CAST(regiao_imediata_id AS BIGINT) AS regiao_imediata_id,
            TRIM(regiao_imediata_nome) AS regiao_imediata_nome,
            _ingested_at_utc AS _bronze_ingested_at_utc,
            CURRENT_TIMESTAMP AS _silver_processed_at_utc
        FROM read_parquet('{_sql_path(BRONZE_MUNICIPIOS)}')
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY codigo_ibge
            ORDER BY _ingested_at_utc DESC
        ) = 1
        ORDER BY codigo_ibge ASC
    """
    return _export_query_atomic(con, select_sql, SILVER_DIM_MUNICIPIOS)


def build_fato_censo2022(con: duckdb.DuckDBPyConnection) -> int:
    """Limpa símbolos especiais do IBGE, converte tipos e pivota as métricas do Censo 2022."""
    if not BRONZE_CENSO2022.exists():
        raise FileNotFoundError(f"Arquivo Bronze não encontrado: {BRONZE_CENSO2022}")

    select_sql = f"""
        WITH base_limpa AS (
            SELECT
                CAST(codigo_ibge AS BIGINT) AS codigo_ibge,
                CAST(TRIM(periodo) AS INTEGER) AS ano_censo,
                CAST(variavel_id AS BIGINT) AS variavel_id,
                CASE
                    WHEN TRIM(valor_raw) IN ('', '-', '..', '...', 'X', 'null', 'NULL') THEN NULL
                    ELSE REPLACE(TRIM(valor_raw), ',', '.')
                END AS valor_sanitizado,
                _ingested_at_utc
            FROM read_parquet('{_sql_path(BRONZE_CENSO2022)}')
        )
        SELECT
            codigo_ibge,
            ano_censo,
            MAX(CASE WHEN variavel_id = 93 THEN TRY_CAST(valor_sanitizado AS BIGINT) END) AS populacao_residente,
            MAX(CASE WHEN variavel_id = 6318 THEN TRY_CAST(valor_sanitizado AS DOUBLE) END) AS area_km2,
            MAX(CASE WHEN variavel_id = 614 THEN TRY_CAST(valor_sanitizado AS DOUBLE) END) AS densidade_demografica,
            MAX(_ingested_at_utc) AS _bronze_ingested_at_utc,
            CURRENT_TIMESTAMP AS _silver_processed_at_utc
        FROM base_limpa
        GROUP BY codigo_ibge, ano_censo
        ORDER BY codigo_ibge ASC, ano_censo ASC
    """
    return _export_query_atomic(con, select_sql, SILVER_FATO_CENSO2022)


def run() -> None:
    con = duckdb.connect(database=":memory:")
    try:
        build_dim_municipios(con)
        build_fato_censo2022(con)
    finally:
        con.close()


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logger.exception("Falha ao construir camada Silver: %s", exc)
        sys.exit(1)
