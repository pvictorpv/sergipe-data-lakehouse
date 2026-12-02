"""Construção da camada Gold analítica (Gestão Pública / EGD Sergipe) usando DuckDB SQL.

Cruza a Dimensão Conformada (dim_municipios_se) com as Tabelas Fato da Silver e gera atomicamente:
1. data/gold/agg_demografia_regiao_imediata_se.parquet
   - Agregação demográfica por Região Imediata (IBGE).
2. data/gold/ranking_municipios_populacao_se.parquet
   - Ranking estadual dos 75 municípios com participação individual e acumulada.
3. data/gold/agg_territorios_planejamento_se.parquet
   - Visão intersetorial por Território de Planejamento (SEPLAN/SE): Demografia + Educação + Economia.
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
SILVER_FATO_ALFABETIZACAO = PROJECT_ROOT / "data" / "silver" / "fato_educacao_alfabetizacao_se.parquet"
SILVER_FATO_PIB = PROJECT_ROOT / "data" / "silver" / "fato_pib_municipios_se.parquet"

GOLD_AGG_REGIAO_IMEDIATA = PROJECT_ROOT / "data" / "gold" / "agg_demografia_regiao_imediata_se.parquet"
GOLD_RANKING_MUNICIPIOS = PROJECT_ROOT / "data" / "gold" / "ranking_municipios_populacao_se.parquet"
GOLD_AGG_TERRITORIOS = PROJECT_ROOT / "data" / "gold" / "agg_territorios_planejamento_se.parquet"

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
    """Agrega população, área e densidade ponderada por Região Imediata (IBGE)."""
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
                d.territorio_planejamento,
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
            territorio_planejamento,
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


def build_agg_territorios_planejamento(con: duckdb.DuckDBPyConnection) -> int:
    """Agrega Demografia, Educação e Economia pelos 8 Territórios de Planejamento (SEPLAN/SE).

    Transparência temporal explícita:
    - População e Alfabetização: Censo 2022
    - PIB Total e PIB per capita: último exercício oficial (2023)
    - VAB setorial / Dependência da Adm. Pública: último exercício com abertura setorial completa (2021)
    """
    select_sql = f"""
        WITH pib_recente AS (
            SELECT *
            FROM read_parquet('{_sql_path(SILVER_FATO_PIB)}')
            WHERE ano_referencia = (
                SELECT MAX(ano_referencia)
                FROM read_parquet('{_sql_path(SILVER_FATO_PIB)}')
                WHERE pib_mil_reais IS NOT NULL
            )
        ),
        pib_setorial AS (
            SELECT *
            FROM read_parquet('{_sql_path(SILVER_FATO_PIB)}')
            WHERE ano_referencia = (
                SELECT MAX(ano_referencia)
                FROM read_parquet('{_sql_path(SILVER_FATO_PIB)}')
                WHERE vab_adm_publica_mil_reais IS NOT NULL
            )
        ),
        consolidado AS (
            SELECT
                d.territorio_planejamento,
                c.ano_censo AS ano_censo_populacao,
                a.ano_referencia AS ano_alfabetizacao,
                pr.ano_referencia AS ano_pib,
                ps.ano_referencia AS ano_vab_setorial,
                CAST(COUNT(*) AS BIGINT) AS total_municipios,
                CAST(SUM(c.populacao_residente) AS BIGINT) AS populacao_total,
                SUM(c.area_km2) AS area_total_km2,
                SUM(pr.pib_mil_reais) AS pib_total_mil_reais,
                SUM(ps.pib_mil_reais) AS pib_base_setorial_mil_reais,
                SUM(ps.vab_adm_publica_mil_reais) AS vab_adm_publica_total_mil_reais,
                SUM(
                    ps.vab_agropecuaria_mil_reais
                    + ps.vab_industria_mil_reais
                    + ps.vab_servicos_privados_mil_reais
                    + ps.vab_adm_publica_mil_reais
                ) AS vab_total_mil_reais,
                SUM(a.taxa_alfabetizacao_pct * c.populacao_residente) / NULLIF(SUM(c.populacao_residente), 0)
                    AS taxa_alfabetizacao_ponderada_pct,
                AVG(a.taxa_alfabetizacao_pct) AS taxa_alfabetizacao_media_simples_pct
            FROM read_parquet('{_sql_path(SILVER_DIM_MUNICIPIOS)}') d
            INNER JOIN read_parquet('{_sql_path(SILVER_FATO_CENSO2022)}') c
                ON d.codigo_ibge = c.codigo_ibge
            INNER JOIN read_parquet('{_sql_path(SILVER_FATO_ALFABETIZACAO)}') a
                ON d.codigo_ibge = a.codigo_ibge
            INNER JOIN pib_recente pr
                ON d.codigo_ibge = pr.codigo_ibge
            INNER JOIN pib_setorial ps
                ON d.codigo_ibge = ps.codigo_ibge
            GROUP BY
                d.territorio_planejamento,
                c.ano_censo,
                a.ano_referencia,
                pr.ano_referencia,
                ps.ano_referencia
        )
        SELECT
            territorio_planejamento,
            ano_censo_populacao,
            ano_alfabetizacao,
            ano_pib,
            ano_vab_setorial,
            total_municipios,
            populacao_total,
            ROUND(area_total_km2, 3) AS area_total_km2,
            ROUND(CAST(populacao_total AS DOUBLE) / NULLIF(area_total_km2, 0), 2) AS densidade_demografica_ponderada,
            ROUND(pib_total_mil_reais, 2) AS pib_total_mil_reais,
            ROUND(100.0 * pib_total_mil_reais / SUM(pib_total_mil_reais) OVER (), 2) AS participacao_pib_estado_pct,
            ROUND((pib_total_mil_reais * 1000.0) / NULLIF(CAST(populacao_total AS DOUBLE), 0), 2) AS pib_per_capita_reais,
            ROUND(
                100.0 * (pib_total_mil_reais - pib_base_setorial_mil_reais)
                / NULLIF(pib_base_setorial_mil_reais, 0),
                2
            ) AS crescimento_pib_nominal_pct,
            ROUND(100.0 * vab_adm_publica_total_mil_reais / NULLIF(vab_total_mil_reais, 0), 2) AS dependencia_adm_publica_pct,
            ROUND(taxa_alfabetizacao_ponderada_pct, 2) AS taxa_alfabetizacao_ponderada_pct,
            ROUND(taxa_alfabetizacao_media_simples_pct, 2) AS taxa_alfabetizacao_media_simples_pct,
            CURRENT_TIMESTAMP AS _gold_processed_at_utc
        FROM consolidado
        ORDER BY pib_total_mil_reais DESC, territorio_planejamento ASC
    """
    return _export_query_atomic(con, select_sql, GOLD_AGG_TERRITORIOS)


def run() -> None:
    required_files = (
        SILVER_DIM_MUNICIPIOS,
        SILVER_FATO_CENSO2022,
        SILVER_FATO_ALFABETIZACAO,
        SILVER_FATO_PIB,
    )
    for required in required_files:
        if not required.exists():
            raise FileNotFoundError(f"Arquivo Silver não encontrado: {required}")

    con = duckdb.connect(database=":memory:")
    try:
        build_agg_regiao_imediata(con)
        build_ranking_municipios(con)
        build_agg_territorios_planejamento(con)
    finally:
        con.close()


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logger.exception("Falha ao construir camada Gold: %s", exc)
        sys.exit(1)
