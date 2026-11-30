"""Checagem de qualidade da camada Bronze de municípios de Sergipe usando DuckDB.

Validações obrigatórias:
- Exatamente 75 municípios.
- Exatamente 75 códigos IBGE únicos.
- Zero nomes nulos ou vazios.
- Presença de metadados de linhagem (_ingested_at_utc e _source_url).
- Contagem agrupada por região imediata.
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]
BRONZE_PATH = PROJECT_ROOT / "data" / "bronze" / "ibge_municipios_se.parquet"

EXPECTED_MUNICIPIOS = 75


def validate_bronze_municipios(parquet_path: Path = BRONZE_PATH) -> bool:
    if not parquet_path.exists():
        print(f"[ERRO] Arquivo Parquet não encontrado: {parquet_path}")
        return False

    con = duckdb.connect(database=":memory:")
    try:
        metrics_query = """
            SELECT
                COUNT(*) AS total_registros,
                COUNT(DISTINCT codigo_ibge) AS codigos_ibge_unicos,
                COUNT(*) FILTER (WHERE nome IS NULL OR TRIM(nome) = '') AS nomes_nulos_ou_vazios,
                COUNT(*) FILTER (WHERE _ingested_at_utc IS NULL) AS sem_ingested_at,
                COUNT(*) FILTER (WHERE _source_url IS NULL OR TRIM(_source_url) = '') AS sem_source_url
            FROM read_parquet(?)
        """
        (
            total_registros,
            codigos_ibge_unicos,
            nomes_nulos_ou_vazios,
            sem_ingested_at,
            sem_source_url,
        ) = con.execute(metrics_query, [str(parquet_path)]).fetchone()

        checks = [
            ("Total de municípios == 75", total_registros == EXPECTED_MUNICIPIOS, total_registros),
            ("Códigos IBGE únicos == 75", codigos_ibge_unicos == EXPECTED_MUNICIPIOS, codigos_ibge_unicos),
            ("Nomes nulos ou vazios == 0", nomes_nulos_ou_vazios == 0, nomes_nulos_ou_vazios),
            ("Metadado _ingested_at_utc nulo == 0", sem_ingested_at == 0, sem_ingested_at),
            ("Metadado _source_url nulo/vazio == 0", sem_source_url == 0, sem_source_url),
        ]

        print("=== Validação de Qualidade — Bronze: Municípios de Sergipe (IBGE) ===")
        print(f"Arquivo: {parquet_path}\n")

        all_passed = True
        for label, passed, value in checks:
            status = "OK" if passed else "FALHA"
            print(f"[{status}] {label} (observado: {value})")
            if not passed:
                all_passed = False

        group_query = """
            SELECT
                regiao_imediata_id,
                regiao_imediata_nome,
                COUNT(*) AS total_municipios
            FROM read_parquet(?)
            GROUP BY regiao_imediata_id, regiao_imediata_nome
            ORDER BY total_municipios DESC, regiao_imediata_nome ASC
        """
        rows = con.execute(group_query, [str(parquet_path)]).fetchall()

        print("\n=== Contagem de Municípios por Região Imediata ===")
        print(f"{'ID':<10} {'Região Imediata':<35} {'Municípios':>10}")
        print("-" * 57)
        for regiao_id, regiao_nome, total in rows:
            print(f"{str(regiao_id):<10} {str(regiao_nome):<35} {total:>10}")

        print("-" * 57)
        print(f"{'TOTAL':<46} {sum(r[2] for r in rows):>10}")

        return all_passed
    finally:
        con.close()


if __name__ == "__main__":
    success = validate_bronze_municipios()
    sys.exit(0 if success else 1)
