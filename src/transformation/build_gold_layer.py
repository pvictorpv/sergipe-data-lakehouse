"""Construção da camada Gold analítica (Gestão Pública / Demografia SE) usando DuckDB SQL.

Cruza dim_municipios_se com fato_censo2022_demografia_se e gera atomicamente:
1. data/gold/agg_demografia_regiao_imediata_se.parquet
   - Agregação por Região Imediata com densidade demográfica ponderada e % do estado.
2. data/gold/ranking_municipios_populacao_se.parquet
   - Ranking estadual dos 75 municípios com participação individual e acumulada.
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_DIM_MUNICIPIOS = PROJECT_ROOT / "data" / "silver" / "dim_municipios_se.parquet"
SILVER_FATO_CENSO2022 = PROJECT_ROOT / "data" / "silver" / "fato_censo2022_demografia_se.parquet"

GOLD_AGG_REGIAO_IMEDIATA = PROJECT_ROOT / "data" / "gold" / "agg_demografia_regiao_imediata_se.parquet"
GOLD_RANKING_MUNICIPIOS = PROJECT_ROOT / "data" / "gold" / "ranking_municipios_populacao_se.parquet"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def _sql_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def _export_query_atomic(con: duckdb.DuckDBPyConnection, select_sql: str, output_path: Path) -> int:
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
    logger.info("Gold gravada com sucesso: %s (%d linhas)", output_path, row_count)
    return row_count


def build_agg_regiao_imediata(con: duckdb.DuckDBPyConnection) -> int:
    """Agrega população, área e densidade ponderada por Região Imediata."""
    select_sql = f"""
        WITH agrupado AS (
            SELECT
                f.ano_censo,
                d.regiao_imediata_id,
                d.regiao_imediata_nome,
                CAST(COUNT(*) AS BIGINT) AS total_municipios,
                CAST(SUM(f.populacao_residente) AS BIGINT) AS populacao_total,
                SUM(f.area_km2) AS area_total_km2
            FROM read_parquet('{_sql_path(SILVER_DIM_MUNICIPIOS)}') d
            INNER JOIN read_parquet('{_sql_path(SILVER_FATO_CENSO2022)}') f
                ON d.codigo_ibge = f.codigo_ibge
            GROUP BY f.ano_censo, d.regiao_imediata_id, d.regiao_imediata_nome
        )
        SELECT
            ano_censo,
            regiao_imediata_id,
            regiao_imediata_nome,
            total_municipios,
            populacao_total,
            ROUND(area_total_km2, 3) AS area_total_km2,
            ROUND(CAST(populacao_total AS DOUBLE) / NULLIF(area_total_km2, 0), 2) AS densidade_demografica_ponderada,
            ROUND(100.0 * populacao_total / SUM(populacao_total) OVER (), 2) AS participacao_populacao_pct,
            ROUND(100.0 * area_total_km2 / SUM(area_total_km2) OVER (), 2) AS participacao_area_pct,
            CURRENT_TIMESTAMP AS _gold_processed_at_utc
        FROM agrupado
        ORDER BY populacao_total DESC, regiao_imediata_nome ASC
    """
    return _export_query_atomic(con, select_sql, GOLD_AGG_REGIAO_IMEDIATA)


def build_ranking_municipios(con: duckdb.DuckDBPyConnection) -> int:
    """Constrói o ranking completo dos municípios de Sergipe com curva acumulada."""
    select_sql = f"""
        WITH base AS (
            SELECT
                f.ano_censo,
                d.codigo_ibge,
                d.nome AS municipio_nome,
                d.regiao_imediata_nome,
                d.regiao_intermediaria_nome,
                f.populacao_residente,
                f.area_km2,
                f.densidade_demografica
            FROM read_parquet('{_sql_path(SILVER_DIM_MUNICIPIOS)}') d
            INNER JOIN read_parquet('{_sql_path(SILVER_FATO_CENSO2022)}') f
                ON d.codigo_ibge = f.codigo_ibge
        )
        SELECT
            ano_censo,
            RANK() OVER (ORDER BY populacao_residente DESC) AS ranking_populacao,
            codigo_ibge,
            municipio_nome,
            regiao_imediata_nome,
            regiao_intermediaria_nome,
            populacao_residente,
            ROUND(area_km2, 3) AS area_km2,
            ROUND(densidade_demografica, 2) AS densidade_demografica,
            ROUND(100.0 * populacao_residente / SUM(populacao_residente) OVER (), 2) AS participacao_estado_pct,
            ROUND(
                100.0 * SUM(populacao_residente) OVER (
                    ORDER BY populacao_residente DESC, codigo_ibge ASC
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) / SUM(populacao_residente) OVER (),
                2
            ) AS participacao_acumulada_pct,
            CURRENT_TIMESTAMP AS _gold_processed_at_utc
        FROM base
        ORDER BY ranking_populacao ASC, codigo_ibge ASC
    """
    return _export_query_atomic(con, select_sql, GOLD_RANKING_MUNICIPIOS)


def run() -> None:
    for required in (SILVER_DIM_MUNICIPIOS, SILVER_FATO_CENSO2022):
        if not required.exists():
            raise FileNotFoundError(f"Arquivo Silver não encontrado: {required}")

    con = duckdb.connect(database=":memory:")
    try:
        build_agg_regiao_imediata(con)
        build_ranking_municipios(con)
    finally:
        con.close()


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logger.exception("Falha ao construir camada Gold: %s", exc)
        sys.exit(1)
