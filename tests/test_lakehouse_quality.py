"""Suíte de testes automatizados de qualidade e contratos de dados do Sergipe Data Lakehouse.

Execução:
    pytest -v
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]

BRONZE_CNES = PROJECT_ROOT / "data" / "bronze" / "datasus_cnes_estabelecimentos_se.parquet"

SILVER_DIM = PROJECT_ROOT / "data" / "silver" / "dim_municipios_se.parquet"
SILVER_CENSO = PROJECT_ROOT / "data" / "silver" / "fato_censo2022_demografia_se.parquet"
SILVER_ALFAB = PROJECT_ROOT / "data" / "silver" / "fato_educacao_alfabetizacao_se.parquet"
SILVER_PIB = PROJECT_ROOT / "data" / "silver" / "fato_pib_municipios_se.parquet"
SILVER_SAUDE = PROJECT_ROOT / "data" / "silver" / "fato_saude_cnes_se.parquet"

GOLD_REGIAO = PROJECT_ROOT / "data" / "gold" / "agg_demografia_regiao_imediata_se.parquet"
GOLD_RANKING = PROJECT_ROOT / "data" / "gold" / "ranking_municipios_populacao_se.parquet"
GOLD_MART = PROJECT_ROOT / "data" / "gold" / "mart_inteligencia_intersetorial_se.parquet"
GOLD_TERRITORIOS = PROJECT_ROOT / "data" / "gold" / "agg_territorios_planejamento_se.parquet"

EXPECTED_MUNICIPIOS = 75
EXPECTED_TERRITORIOS = 8


@pytest.fixture(scope="module")
def con() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect(database=":memory:")
    yield connection
    connection.close()


def test_required_parquet_artifacts_exist() -> None:
    for path in (
        BRONZE_CNES,
        SILVER_DIM,
        SILVER_CENSO,
        SILVER_ALFAB,
        SILVER_PIB,
        SILVER_SAUDE,
        GOLD_REGIAO,
        GOLD_RANKING,
        GOLD_MART,
        GOLD_TERRITORIOS,
    ):
        assert path.exists(), f"Artefato obrigatório ausente: {path}"


def test_dim_municipios_contract_and_seplan_territories(con: duckdb.DuckDBPyConnection) -> None:
    total, unicos, nomes_invalidos, territorios_distintos, territorios_nulos = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(DISTINCT codigo_ibge),
            COUNT(*) FILTER (
                WHERE nome IS NULL OR TRIM(nome) = ''
                   OR nome_normalizado IS NULL OR TRIM(nome_normalizado) = ''
            ),
            COUNT(DISTINCT territorio_planejamento),
            COUNT(*) FILTER (
                WHERE territorio_planejamento IS NULL OR TRIM(territorio_planejamento) = ''
            )
        FROM read_parquet(?)
        """,
        [str(SILVER_DIM)],
    ).fetchone()

    assert total == EXPECTED_MUNICIPIOS
    assert unicos == EXPECTED_MUNICIPIOS
    assert nomes_invalidos == 0
    assert territorios_distintos == EXPECTED_TERRITORIOS
    assert territorios_nulos == 0


def test_cnes_bronze_6digit_to_7digit_reconciliation_zero_orphans(con: duckdb.DuckDBPyConnection) -> None:
    total_cnes, sem_correspondencia = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE d.codigo_ibge IS NULL)
        FROM read_parquet(?) c
        LEFT JOIN read_parquet(?) d
            ON c.codigo_municipio_raw = (d.codigo_ibge // 10)
        """,
        [str(BRONZE_CNES), str(SILVER_DIM)],
    ).fetchone()

    assert total_cnes > 0
    assert sem_correspondencia == 0, "Há estabelecimentos CNES cujo código de 6 dígitos não casou com a dimensão"


@pytest.mark.parametrize(
    ("fato_path", "expected_rows"),
    [
        (SILVER_CENSO, EXPECTED_MUNICIPIOS),
        (SILVER_ALFAB, EXPECTED_MUNICIPIOS),
        (SILVER_PIB, EXPECTED_MUNICIPIOS * 3),  # Série 2021-2023 (75 x 3)
        (SILVER_SAUDE, EXPECTED_MUNICIPIOS),
    ],
    ids=[
        "fato_censo2022",
        "fato_educacao_alfabetizacao",
        "fato_pib_municipios_2021_2023",
        "fato_saude_cnes",
    ],
)
def test_referential_integrity_all_facts_vs_dimension(
    con: duckdb.DuckDBPyConnection, fato_path: Path, expected_rows: int
) -> None:
    total, unicos = con.execute(
        "SELECT COUNT(*), COUNT(DISTINCT codigo_ibge) FROM read_parquet(?)",
        [str(fato_path)],
    ).fetchone()
    assert total == expected_rows
    assert unicos == EXPECTED_MUNICIPIOS

    dim_sem_fato = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?) d
        LEFT JOIN read_parquet(?) f ON d.codigo_ibge = f.codigo_ibge
        WHERE f.codigo_ibge IS NULL
        """,
        [str(SILVER_DIM), str(fato_path)],
    ).fetchone()[0]

    fato_sem_dim = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?) f
        LEFT JOIN read_parquet(?) d ON f.codigo_ibge = d.codigo_ibge
        WHERE d.codigo_ibge IS NULL
        """,
        [str(fato_path), str(SILVER_DIM)],
    ).fetchone()[0]

    assert dim_sem_fato == 0, f"Há municípios da dimensão ausentes em {fato_path.name}"
    assert fato_sem_dim == 0, f"Há chaves órfãs em {fato_path.name} ausentes na dimensão"


def test_domain_ranges_all_silver_facts(con: duckdb.DuckDBPyConnection) -> None:
    censo_invalidos = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE populacao_residente IS NULL OR populacao_residente <= 0
           OR area_km2 IS NULL OR area_km2 <= 0
           OR densidade_demografica IS NULL OR densidade_demografica <= 0
        """,
        [str(SILVER_CENSO)],
    ).fetchone()[0]
    assert censo_invalidos == 0

    alfab_invalidos = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE taxa_alfabetizacao_pct IS NULL
           OR taxa_alfabetizacao_pct < 0
           OR taxa_alfabetizacao_pct > 100
        """,
        [str(SILVER_ALFAB)],
    ).fetchone()[0]
    assert alfab_invalidos == 0

    pib_total_invalidos = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE pib_mil_reais IS NULL OR pib_mil_reais <= 0
        """,
        [str(SILVER_PIB)],
    ).fetchone()[0]
    assert pib_total_invalidos == 0

    vab_setorial_invalidos = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE ano_referencia = 2021
          AND (
              vab_adm_publica_mil_reais IS NULL OR vab_adm_publica_mil_reais <= 0
              OR vab_servicos_privados_mil_reais IS NULL OR vab_servicos_privados_mil_reais <= 0
          )
        """,
        [str(SILVER_PIB)],
    ).fetchone()[0]
    assert vab_setorial_invalidos == 0

    saude_invalidos = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE total_estabelecimentos_ativos <= 0
           OR estabelecimentos_sus <= 0
           OR estabelecimentos_sus > total_estabelecimentos_ativos
           OR unidades_atencao_basica > total_estabelecimentos_ativos
           OR hospitais_e_urgencia > total_estabelecimentos_ativos
        """,
        [str(SILVER_SAUDE)],
    ).fetchone()[0]
    assert saude_invalidos == 0


def test_gold_mart_intersetorial_contract_and_priority_index(con: duckdb.DuckDBPyConnection) -> None:
    total, unicos, scores_invalidos, faixas_invalidas, formula_drift = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(DISTINCT codigo_ibge),
            COUNT(*) FILTER (
                WHERE indice_prioridade_social IS NULL
                   OR indice_prioridade_social < 0 OR indice_prioridade_social > 100
                   OR score_prioridade_educacao < 0 OR score_prioridade_educacao > 100
                   OR score_prioridade_economia < 0 OR score_prioridade_economia > 100
                   OR score_prioridade_saude < 0 OR score_prioridade_saude > 100
            ),
            COUNT(*) FILTER (
                WHERE faixa_prioridade NOT IN ('Crítica', 'Alta', 'Moderada', 'Baixa')
            ),
            MAX(
                ABS(
                    indice_prioridade_social
                    - ROUND(
                        0.40 * score_prioridade_educacao
                        + 0.30 * score_prioridade_economia
                        + 0.30 * score_prioridade_saude,
                        2
                    )
                )
            )
        FROM read_parquet(?)
        """,
        [str(GOLD_MART)],
    ).fetchone()

    assert total == EXPECTED_MUNICIPIOS
    assert unicos == EXPECTED_MUNICIPIOS
    assert scores_invalidos == 0
    assert faixas_invalidas == 0
    assert formula_drift <= 0.02


def test_reconciliation_silver_to_gold_mart_and_territorios(con: duckdb.DuckDBPyConnection) -> None:
    pop_silver = con.execute(
        "SELECT SUM(populacao_residente) FROM read_parquet(?)",
        [str(SILVER_CENSO)],
    ).fetchone()[0]

    pib_silver_2023 = con.execute(
        "SELECT SUM(pib_mil_reais) FROM read_parquet(?) WHERE ano_referencia = 2023",
        [str(SILVER_PIB)],
    ).fetchone()[0]

    est_ativos_silver, est_sus_silver, ubs_silver = con.execute(
        """
        SELECT
            SUM(total_estabelecimentos_ativos),
            SUM(estabelecimentos_sus),
            SUM(unidades_atencao_basica)
        FROM read_parquet(?)
        """,
        [str(SILVER_SAUDE)],
    ).fetchone()

    # Reconciliação Silver -> Gold Data Mart (75 municípios)
    pop_mart, pib_mart, ativos_mart, sus_mart, ubs_mart = con.execute(
        """
        SELECT
            SUM(populacao_residente),
            SUM(pib_mil_reais),
            SUM(total_estabelecimentos_ativos),
            SUM(estabelecimentos_sus),
            SUM(unidades_atencao_basica)
        FROM read_parquet(?)
        """,
        [str(GOLD_MART)],
    ).fetchone()

    assert pop_mart == pop_silver
    assert abs(pib_mart - pib_silver_2023) < 1.0
    assert ativos_mart == est_ativos_silver
    assert sus_mart == est_sus_silver
    assert ubs_mart == ubs_silver

    # Reconciliação Silver -> Gold Territórios SEPLAN (8 territórios)
    (
        qtd_territorios,
        mun_gold,
        pop_gold,
        pib_gold,
        soma_pct_pib,
        ativos_gold,
        sus_gold,
        ubs_gold,
        prio_nulos,
    ) = con.execute(
        """
        SELECT
            COUNT(*),
            SUM(total_municipios),
            SUM(populacao_total),
            SUM(pib_total_mil_reais),
            ROUND(SUM(participacao_pib_estado_pct), 2),
            SUM(total_estabelecimentos_ativos),
            SUM(total_estabelecimentos_sus),
            SUM(total_unidades_atencao_basica),
            COUNT(*) FILTER (WHERE indice_prioridade_medio_ponderado IS NULL)
        FROM read_parquet(?)
        """,
        [str(GOLD_TERRITORIOS)],
    ).fetchone()

    assert qtd_territorios == EXPECTED_TERRITORIOS
    assert mun_gold == EXPECTED_MUNICIPIOS
    assert pop_gold == pop_silver
    assert abs(pib_gold - pib_silver_2023) < 1.0
    assert abs(soma_pct_pib - 100.0) <= 0.1
    assert ativos_gold == est_ativos_silver
    assert sus_gold == est_sus_silver
    assert ubs_gold == ubs_silver
    assert prio_nulos == 0


def test_reconciliation_silver_to_gold_regiao_and_ranking(con: duckdb.DuckDBPyConnection) -> None:
    pop_silver = con.execute(
        "SELECT SUM(populacao_residente) FROM read_parquet(?)",
        [str(SILVER_CENSO)],
    ).fetchone()[0]

    mun_regiao, pop_regiao = con.execute(
        "SELECT SUM(total_municipios), SUM(populacao_total) FROM read_parquet(?)",
        [str(GOLD_REGIAO)],
    ).fetchone()
    assert mun_regiao == EXPECTED_MUNICIPIOS
    assert pop_regiao == pop_silver

    total_rank, pop_rank, max_acum = con.execute(
        "SELECT COUNT(*), SUM(populacao_residente), MAX(participacao_acumulada_pct) FROM read_parquet(?)",
        [str(GOLD_RANKING)],
    ).fetchone()
    assert total_rank == EXPECTED_MUNICIPIOS
    assert pop_rank == pop_silver
    assert max_acum == 100.0
