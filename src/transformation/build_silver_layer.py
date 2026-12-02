"""Construção da camada Silver dimensional usando DuckDB SQL.

Lê os Parquets brutos da Bronze + seed institucional de Territórios de Planejamento (SEPLAN)
e gera de forma atômica e idempotente:
1. data/silver/dim_municipios_se.parquet (Dimensão conformada dos 75 municípios + Territórios SEPLAN)
2. data/silver/fato_censo2022_demografia_se.parquet (Fato demográfica Censo 2022)
3. data/silver/fato_educacao_alfabetizacao_se.parquet (Fato Educação — Alfabetização Censo 2022)
4. data/silver/fato_pib_municipios_se.parquet (Fato Economia — PIB dos Municípios 2021-2023)
5. data/silver/fato_saude_cnes_se.parquet (Fato Saúde — CNES/DataSUS reconciliado de 6 para 7 dígitos)
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SEED_TERRITORIOS = PROJECT_ROOT / "seeds" / "territorios_planejamento_se.csv"

BRONZE_MUNICIPIOS = PROJECT_ROOT / "data" / "bronze" / "ibge_municipios_se.parquet"
BRONZE_CENSO2022 = PROJECT_ROOT / "data" / "bronze" / "ibge_censo2022_populacao_se.parquet"
BRONZE_ALFABETIZACAO = PROJECT_ROOT / "data" / "bronze" / "ibge_censo2022_alfabetizacao_se.parquet"
BRONZE_PIB = PROJECT_ROOT / "data" / "bronze" / "ibge_pib_municipios_se.parquet"
BRONZE_CNES = PROJECT_ROOT / "data" / "bronze" / "datasus_cnes_estabelecimentos_se.parquet"

SILVER_DIM_MUNICIPIOS = PROJECT_ROOT / "data" / "silver" / "dim_municipios_se.parquet"
SILVER_FATO_CENSO2022 = PROJECT_ROOT / "data" / "silver" / "fato_censo2022_demografia_se.parquet"
SILVER_FATO_ALFABETIZACAO = PROJECT_ROOT / "data" / "silver" / "fato_educacao_alfabetizacao_se.parquet"
SILVER_FATO_PIB = PROJECT_ROOT / "data" / "silver" / "fato_pib_municipios_se.parquet"
SILVER_FATO_SAUDE_CNES = PROJECT_ROOT / "data" / "silver" / "fato_saude_cnes_se.parquet"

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
    """Padroniza os municípios do IBGE e enriquece com os 8 Territórios de Planejamento (SEPLAN)."""
    for required in (BRONZE_MUNICIPIOS, SEED_TERRITORIOS):
        if not required.exists():
            raise FileNotFoundError(f"Arquivo necessário não encontrado: {required}")

    select_sql = f"""
        WITH municipios_dedup AS (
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
                _ingested_at_utc
            FROM read_parquet('{_sql_path(BRONZE_MUNICIPIOS)}')
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY codigo_ibge
                ORDER BY _ingested_at_utc DESC
            ) = 1
        ),
        territorios_seed AS (
            SELECT
                CAST(codigo_ibge AS BIGINT) AS codigo_ibge,
                TRIM(territorio_planejamento) AS territorio_planejamento,
                TRIM(norma_referencia) AS territorio_norma_referencia
            FROM read_csv_auto('{_sql_path(SEED_TERRITORIOS)}', header=true)
        )
        SELECT
            m.codigo_ibge,
            m.nome,
            m.nome_normalizado,
            t.territorio_planejamento,
            t.territorio_norma_referencia,
            m.uf_id,
            m.uf_sigla,
            m.uf_nome,
            m.regiao_id,
            m.regiao_sigla,
            m.regiao_nome,
            m.mesorregiao_id,
            m.mesorregiao_nome,
            m.microrregiao_id,
            m.microrregiao_nome,
            m.regiao_intermediaria_id,
            m.regiao_intermediaria_nome,
            m.regiao_imediata_id,
            m.regiao_imediata_nome,
            m._ingested_at_utc AS _bronze_ingested_at_utc,
            CURRENT_TIMESTAMP AS _silver_processed_at_utc
        FROM municipios_dedup m
        LEFT JOIN territorios_seed t
            ON m.codigo_ibge = t.codigo_ibge
        ORDER BY m.codigo_ibge ASC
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


def build_fato_alfabetizacao(con: duckdb.DuckDBPyConnection) -> int:
    """Constrói a Tabela Fato de Educação (Taxa de Alfabetização 15+ anos — Censo 2022)."""
    if not BRONZE_ALFABETIZACAO.exists():
        raise FileNotFoundError(f"Arquivo Bronze não encontrado: {BRONZE_ALFABETIZACAO}")

    select_sql = f"""
        WITH base_limpa AS (
            SELECT
                CAST(codigo_ibge AS BIGINT) AS codigo_ibge,
                CAST(TRIM(periodo) AS INTEGER) AS ano_referencia,
                CASE
                    WHEN TRIM(valor_raw) IN ('', '-', '..', '...', 'X', 'null', 'NULL') THEN NULL
                    ELSE REPLACE(TRIM(valor_raw), ',', '.')
                END AS valor_sanitizado,
                _ingested_at_utc
            FROM read_parquet('{_sql_path(BRONZE_ALFABETIZACAO)}')
            WHERE variavel_id = 2513
        )
        SELECT
            codigo_ibge,
            ano_referencia,
            MAX(TRY_CAST(valor_sanitizado AS DOUBLE)) AS taxa_alfabetizacao_pct,
            MAX(_ingested_at_utc) AS _bronze_ingested_at_utc,
            CURRENT_TIMESTAMP AS _silver_processed_at_utc
        FROM base_limpa
        GROUP BY codigo_ibge, ano_referencia
        ORDER BY codigo_ibge ASC, ano_referencia ASC
    """
    return _export_query_atomic(con, select_sql, SILVER_FATO_ALFABETIZACAO)


def build_fato_pib_municipios(con: duckdb.DuckDBPyConnection) -> int:
    """Constrói a Tabela Fato de Economia (PIB Municipal e VAB setorial — IBGE 2021-2023)."""
    if not BRONZE_PIB.exists():
        raise FileNotFoundError(f"Arquivo Bronze não encontrado: {BRONZE_PIB}")

    select_sql = f"""
        WITH base_limpa AS (
            SELECT
                CAST(codigo_ibge AS BIGINT) AS codigo_ibge,
                CAST(TRIM(periodo) AS INTEGER) AS ano_referencia,
                CAST(variavel_id AS BIGINT) AS variavel_id,
                CASE
                    WHEN TRIM(valor_raw) IN ('', '-', '..', '...', 'X', 'null', 'NULL') THEN NULL
                    ELSE REPLACE(TRIM(valor_raw), ',', '.')
                END AS valor_sanitizado,
                _ingested_at_utc
            FROM read_parquet('{_sql_path(BRONZE_PIB)}')
        )
        SELECT
            codigo_ibge,
            ano_referencia,
            MAX(CASE WHEN variavel_id = 37 THEN TRY_CAST(valor_sanitizado AS DOUBLE) END) AS pib_mil_reais,
            MAX(CASE WHEN variavel_id = 543 THEN TRY_CAST(valor_sanitizado AS DOUBLE) END) AS impostos_liquidos_mil_reais,
            MAX(CASE WHEN variavel_id = 513 THEN TRY_CAST(valor_sanitizado AS DOUBLE) END) AS vab_agropecuaria_mil_reais,
            MAX(CASE WHEN variavel_id = 517 THEN TRY_CAST(valor_sanitizado AS DOUBLE) END) AS vab_industria_mil_reais,
            MAX(CASE WHEN variavel_id = 6575 THEN TRY_CAST(valor_sanitizado AS DOUBLE) END) AS vab_servicos_privados_mil_reais,
            MAX(CASE WHEN variavel_id = 525 THEN TRY_CAST(valor_sanitizado AS DOUBLE) END) AS vab_adm_publica_mil_reais,
            MAX(_ingested_at_utc) AS _bronze_ingested_at_utc,
            CURRENT_TIMESTAMP AS _silver_processed_at_utc
        FROM base_limpa
        GROUP BY codigo_ibge, ano_referencia
        ORDER BY codigo_ibge ASC, ano_referencia ASC
    """
    return _export_query_atomic(con, select_sql, SILVER_FATO_PIB)


def build_fato_saude_cnes(con: duckdb.DuckDBPyConnection) -> int:
    """Reconcilia o código IBGE de 6 dígitos do DataSUS/CNES com os 7 dígitos oficiais e agrega por município."""
    for required in (BRONZE_CNES, SILVER_DIM_MUNICIPIOS):
        if not required.exists():
            raise FileNotFoundError(f"Arquivo necessário não encontrado: {required}")

    select_sql = f"""
        WITH cnes_dedup AS (
            SELECT
                CAST(codigo_cnes AS BIGINT) AS codigo_cnes,
                CAST(codigo_municipio_raw AS BIGINT) AS codigo_municipio_6d,
                CAST(codigo_tipo_unidade AS BIGINT) AS codigo_tipo_unidade,
                UPPER(TRIM(COALESCE(estabelecimento_faz_atendimento_ambulatorial_sus, ''))) AS atende_sus,
                COALESCE(estabelecimento_possui_atendimento_hospitalar, 0) AS possui_atendimento_hospitalar,
                TRIM(data_atualizacao) AS data_atualizacao,
                _ingested_at_utc
            FROM read_parquet('{_sql_path(BRONZE_CNES)}')
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY codigo_cnes
                ORDER BY _ingested_at_utc DESC
            ) = 1
        ),
        agregado_6d AS (
            SELECT
                codigo_municipio_6d,
                CAST(COUNT(*) AS BIGINT) AS total_estabelecimentos_ativos,
                CAST(COUNT(*) FILTER (WHERE atende_sus = 'SIM') AS BIGINT) AS estabelecimentos_sus,
                CAST(COUNT(*) FILTER (WHERE codigo_tipo_unidade IN (1, 2)) AS BIGINT) AS unidades_atencao_basica,
                CAST(COUNT(*) FILTER (WHERE codigo_tipo_unidade IN (5, 7, 73)) AS BIGINT) AS hospitais_e_urgencia,
                CAST(COUNT(*) FILTER (WHERE possui_atendimento_hospitalar = 1) AS BIGINT) AS estabelecimentos_com_atendimento_hospitalar,
                MAX(data_atualizacao) AS ultima_atualizacao_cnes,
                MAX(_ingested_at_utc) AS _bronze_ingested_at_utc
            FROM cnes_dedup
            GROUP BY codigo_municipio_6d
        )
        SELECT
            d.codigo_ibge,
            CAST(d.codigo_ibge // 10 AS BIGINT) AS codigo_ibge_6d,
            COALESCE(a.total_estabelecimentos_ativos, 0) AS total_estabelecimentos_ativos,
            COALESCE(a.estabelecimentos_sus, 0) AS estabelecimentos_sus,
            COALESCE(a.unidades_atencao_basica, 0) AS unidades_atencao_basica,
            COALESCE(a.hospitais_e_urgencia, 0) AS hospitais_e_urgencia,
            COALESCE(a.estabelecimentos_com_atendimento_hospitalar, 0) AS estabelecimentos_com_atendimento_hospitalar,
            a.ultima_atualizacao_cnes,
            a._bronze_ingested_at_utc,
            CURRENT_TIMESTAMP AS _silver_processed_at_utc
        FROM read_parquet('{_sql_path(SILVER_DIM_MUNICIPIOS)}') d
        LEFT JOIN agregado_6d a
            ON (d.codigo_ibge // 10) = a.codigo_municipio_6d
        ORDER BY d.codigo_ibge ASC
    """
    return _export_query_atomic(con, select_sql, SILVER_FATO_SAUDE_CNES)


def run() -> None:
    con = duckdb.connect(database=":memory:")
    try:
        build_dim_municipios(con)
        build_fato_censo2022(con)
        build_fato_alfabetizacao(con)
        build_fato_pib_municipios(con)
        build_fato_saude_cnes(con)
    finally:
        con.close()


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logger.exception("Falha ao construir camada Silver: %s", exc)
        sys.exit(1)
