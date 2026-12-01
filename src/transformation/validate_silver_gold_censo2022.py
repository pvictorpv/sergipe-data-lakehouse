"""Validação de qualidade, integridade referencial e reconciliação Silver -> Gold (Censo 2022).

Validações bloqueantes usando DuckDB:
1. Dimensão Silver (dim_municipios_se): 75 municípios, 75 chaves únicas, zero nomes nulos.
2. Fato Silver (fato_censo2022_demografia_se): 75 registros, 75 chaves únicas, métricas > 0 e não nulas.
3. Integridade referencial bidirecional: zero órfãos entre Dimensão e Fato.
4. Reconciliação Silver -> Gold: soma de população idêntica (diferença == 0) e curva acumulada fechando em 100%.
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_DIM_MUNICIPIOS = PROJECT_ROOT / "data" / "silver" / "dim_municipios_se.parquet"
SILVER_FATO_CENSO2022 = PROJECT_ROOT / "data" / "silver" / "fato_censo2022_demografia_se.parquet"
GOLD_AGG_REGIAO_IMEDIATA = PROJECT_ROOT / "data" / "gold" / "agg_demografia_regiao_imediata_se.parquet"
GOLD_RANKING_MUNICIPIOS = PROJECT_ROOT / "data" / "gold" / "ranking_municipios_populacao_se.parquet"

EXPECTED_MUNICIPIOS = 75


def validate_silver_and_gold() -> bool:
    required_files = [
        SILVER_DIM_MUNICIPIOS,
        SILVER_FATO_CENSO2022,
        GOLD_AGG_REGIAO_IMEDIATA,
        GOLD_RANKING_MUNICIPIOS,
    ]
    for path in required_files:
        if not path.exists():
            print(f"[ERRO] Arquivo esperado não encontrado: {path}")
            return False

    con = duckdb.connect(database=":memory:")
    try:
        # 1. Qualidade da Dimensão Silver
        dim_total, dim_unicos, dim_nomes_invalidos = con.execute(
            """
            SELECT
                COUNT(*),
                COUNT(DISTINCT codigo_ibge),
                COUNT(*) FILTER (
                    WHERE nome IS NULL OR TRIM(nome) = ''
                       OR nome_normalizado IS NULL OR TRIM(nome_normalizado) = ''
                )
            FROM read_parquet(?)
            """,
            [str(SILVER_DIM_MUNICIPIOS)],
        ).fetchone()

        # 2. Qualidade da Fato Silver
        fato_total, fato_unicos, fato_invalidos, pop_silver = con.execute(
            """
            SELECT
                COUNT(*),
                COUNT(DISTINCT codigo_ibge),
                COUNT(*) FILTER (
                    WHERE populacao_residente IS NULL OR populacao_residente <= 0
                       OR area_km2 IS NULL OR area_km2 <= 0
                       OR densidade_demografica IS NULL OR densidade_demografica <= 0
                ),
                SUM(populacao_residente)
            FROM read_parquet(?)
            """,
            [str(SILVER_FATO_CENSO2022)],
        ).fetchone()

        # 3. Integridade Referencial bidirecional
        dim_sem_fato = con.execute(
            """
            SELECT COUNT(*)
            FROM read_parquet(?) d
            LEFT JOIN read_parquet(?) f ON d.codigo_ibge = f.codigo_ibge
            WHERE f.codigo_ibge IS NULL
            """,
            [str(SILVER_DIM_MUNICIPIOS), str(SILVER_FATO_CENSO2022)],
        ).fetchone()[0]

        fato_sem_dim = con.execute(
            """
            SELECT COUNT(*)
            FROM read_parquet(?) f
            LEFT JOIN read_parquet(?) d ON f.codigo_ibge = d.codigo_ibge
            WHERE d.codigo_ibge IS NULL
            """,
            [str(SILVER_FATO_CENSO2022), str(SILVER_DIM_MUNICIPIOS)],
        ).fetchone()[0]

        # 4. Reconciliação Silver -> Gold
        gold_agg_municipios, pop_gold_agg, soma_pct_agg = con.execute(
            """
            SELECT
                SUM(total_municipios),
                SUM(populacao_total),
                ROUND(SUM(participacao_populacao_pct), 2)
            FROM read_parquet(?)
            """,
            [str(GOLD_AGG_REGIAO_IMEDIATA)],
        ).fetchone()

        gold_rank_total, pop_gold_rank, max_acumulado = con.execute(
            """
            SELECT
                COUNT(*),
                SUM(populacao_residente),
                MAX(participacao_acumulada_pct)
            FROM read_parquet(?)
            """,
            [str(GOLD_RANKING_MUNICIPIOS)],
        ).fetchone()

        diff_pop_agg = pop_silver - pop_gold_agg
        diff_pop_rank = pop_silver - pop_gold_rank

        checks = [
            ("Silver dim_municipios_se: total == 75", dim_total == EXPECTED_MUNICIPIOS, dim_total),
            ("Silver dim_municipios_se: códigos únicos == 75", dim_unicos == EXPECTED_MUNICIPIOS, dim_unicos),
            ("Silver dim_municipios_se: nomes inválidos == 0", dim_nomes_invalidos == 0, dim_nomes_invalidos),
            ("Silver fato_censo2022: total == 75", fato_total == EXPECTED_MUNICIPIOS, fato_total),
            ("Silver fato_censo2022: códigos únicos == 75", fato_unicos == EXPECTED_MUNICIPIOS, fato_unicos),
            ("Silver fato_censo2022: métricas nulas/<=0 == 0", fato_invalidos == 0, fato_invalidos),
            ("Integridade referencial: dim sem fato == 0", dim_sem_fato == 0, dim_sem_fato),
            ("Integridade referencial: fato sem dim == 0", fato_sem_dim == 0, fato_sem_dim),
            ("Reconciliação Gold agg: municípios == 75", gold_agg_municipios == EXPECTED_MUNICIPIOS, gold_agg_municipios),
            ("Reconciliação Gold agg: diferença população Silver-Gold == 0", diff_pop_agg == 0, diff_pop_agg),
            ("Reconciliação Gold agg: soma % população (~100%)", abs(soma_pct_agg - 100.0) <= 0.1, soma_pct_agg),
            ("Reconciliação Gold ranking: total == 75", gold_rank_total == EXPECTED_MUNICIPIOS, gold_rank_total),
            ("Reconciliação Gold ranking: diferença população Silver-Gold == 0", diff_pop_rank == 0, diff_pop_rank),
            ("Reconciliação Gold ranking: % acumulado final == 100.0", max_acumulado == 100.0, max_acumulado),
        ]

        print("=== Validação de Qualidade e Reconciliação — Silver & Gold (Censo 2022 / SE) ===\n")
        all_passed = True
        for label, passed, value in checks:
            status = "OK" if passed else "FALHA"
            print(f"[{status}] {label} (observado: {value})")
            if not passed:
                all_passed = False

        # Relatório Executivo 1: Gold por Região Imediata
        agg_rows = con.execute(
            """
            SELECT
                regiao_imediata_nome,
                total_municipios,
                populacao_total,
                area_total_km2,
                densidade_demografica_ponderada,
                participacao_populacao_pct
            FROM read_parquet(?)
            ORDER BY populacao_total DESC
            """,
            [str(GOLD_AGG_REGIAO_IMEDIATA)],
        ).fetchall()

        print("\n=== Gold: Demografia de Sergipe por Região Imediata (Censo 2022) ===")
        print(
            f"{'Região Imediata':<28} {'Munic.':>6} {'População':>12} "
            f"{'Área (km²)':>12} {'Dens. Pond.':>12} {'% Estado':>9}"
        )
        print("-" * 84)
        for nome, mun, pop, area, dens, pct in agg_rows:
            print(
                f"{nome:<28} {mun:>6} {pop:>12,} {area:>12,.2f} {dens:>12,.2f} {pct:>8.2f}%"
            )
        print("-" * 84)
        print(f"{'TOTAL SERGIPE':<28} {gold_agg_municipios:>6} {pop_silver:>12,}")

        # Relatório Executivo 2: Top 10 Municípios
        top10_rows = con.execute(
            """
            SELECT
                ranking_populacao,
                municipio_nome,
                regiao_imediata_nome,
                populacao_residente,
                densidade_demografica,
                participacao_estado_pct,
                participacao_acumulada_pct
            FROM read_parquet(?)
            ORDER BY ranking_populacao ASC
            LIMIT 10
            """,
            [str(GOLD_RANKING_MUNICIPIOS)],
        ).fetchall()

        print("\n=== Gold: Top 10 Municípios Mais Populosos de Sergipe (Censo 2022) ===")
        print(
            f"{'#':>2} {'Município':<25} {'Região Imediata':<24} "
            f"{'População':>10} {'Densidade':>10} {'% SE':>7} {'% Acum.':>8}"
        )
        print("-" * 92)
        for rank, nome, regiao, pop, dens, pct, acum in top10_rows:
            print(
                f"{rank:>2} {nome:<25} {regiao:<24} {pop:>10,} "
                f"{dens:>10,.2f} {pct:>6.2f}% {acum:>7.2f}%"
            )

        return all_passed
    finally:
        con.close()


if __name__ == "__main__":
    success = validate_silver_and_gold()
    sys.exit(0 if success else 1)
