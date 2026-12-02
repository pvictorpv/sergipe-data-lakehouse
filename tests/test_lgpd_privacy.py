"""Suíte de testes automatizados de privacidade e governança LGPD (Diretriz 5.3.3).

Garante que:
1. Nenhuma coluna de PII direta (nome, CPF, e-mail, telefone, data_nascimento, bairro) vaze para Silver ou Gold.
2. Nenhum padrão textual de CPF ou e-mail exista em qualquer coluna VARCHAR da Silver ou Gold.
3. A pseudonimização HMAC-SHA256 seja determinística, irreversível e dependente da chave secreta.
4. A tabela Gold respeite rigorosamente o k-anonymity (k >= 5) com supressão total das métricas em células pequenas.
"""

from __future__ import annotations

import re
import sys
from datetime import date
from pathlib import Path

import duckdb
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.governance.anonymize_servicos_lgpd import (  # noqa: E402
    K_ANONYMITY_THRESHOLD,
    generalize_age_bracket,
    pseudonymize_cpf,
)

BRONZE_PII = PROJECT_ROOT / "data" / "bronze" / "pii_restricted" / "servicos_digitais_sintetico_se.parquet"
SILVER_DIM = PROJECT_ROOT / "data" / "silver" / "dim_municipios_se.parquet"
SILVER_ANON = PROJECT_ROOT / "data" / "silver" / "fato_servicos_digitais_anonimizado_se.parquet"
GOLD_LGPD = PROJECT_ROOT / "data" / "gold" / "agg_servicos_digitais_territorio_se.parquet"

FORBIDDEN_PII_COLUMNS = {
    "cpf",
    "nome_cidadao",
    "email",
    "telefone",
    "data_nascimento",
    "bairro",
}

CPF_FORMATTED_REGEX = re.compile(r"\b\d{3}\.\d{3}\.\d{3}-\d{2}\b")
CPF_RAW_11_DIGITS_REGEX = re.compile(r"^\d{11}$")
EMAIL_REGEX = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


@pytest.fixture(scope="module")
def con() -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect(database=":memory:")
    yield connection
    connection.close()


def test_lgpd_artifacts_exist() -> None:
    for path in (BRONZE_PII, SILVER_ANON, GOLD_LGPD):
        assert path.exists(), f"Artefato LGPD obrigatório ausente: {path}"


def test_zero_direct_pii_columns_in_silver_and_gold(con: duckdb.DuckDBPyConnection) -> None:
    silver_cols = {
        row[0]
        for row in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(SILVER_ANON)]).fetchall()
    }
    gold_cols = {
        row[0]
        for row in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(GOLD_LGPD)]).fetchall()
    }

    assert FORBIDDEN_PII_COLUMNS.isdisjoint(silver_cols), (
        f"Colunas PII vazaram para a Silver: {FORBIDDEN_PII_COLUMNS & silver_cols}"
    )
    assert FORBIDDEN_PII_COLUMNS.isdisjoint(gold_cols), (
        f"Colunas PII vazaram para a Gold: {FORBIDDEN_PII_COLUMNS & gold_cols}"
    )
    assert "cidadao_token_hmac" in silver_cols
    assert "cidadao_token_hmac" not in gold_cols, "Token individual não deve ser exposto na Gold pública"


@pytest.mark.parametrize("parquet_path", [SILVER_ANON, GOLD_LGPD], ids=["silver_lgpd", "gold_lgpd"])
def test_zero_pii_patterns_leaked_in_text_columns(
    con: duckdb.DuckDBPyConnection, parquet_path: Path
) -> None:
    schema_rows = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(parquet_path)]).fetchall()
    varchar_cols = [col_name for col_name, col_type, *_ in schema_rows if "VARCHAR" in col_type.upper()]

    for col in varchar_cols:
        values = [
            row[0]
            for row in con.execute(
                f'SELECT DISTINCT "{col}" FROM read_parquet(?) WHERE "{col}" IS NOT NULL',
                [str(parquet_path)],
            ).fetchall()
        ]
        for val in values:
            text = str(val)
            assert not CPF_FORMATTED_REGEX.search(text), f"CPF formatado vazou na coluna {col}: {text}"
            assert not CPF_RAW_11_DIGITS_REGEX.match(text), f"Sequência 11 dígitos vazou em {col}: {text}"
            assert not EMAIL_REGEX.search(text), f"E-mail vazou na coluna {col}: {text}"


def test_hmac_pseudonymization_properties() -> None:
    token_formatted = pseudonymize_cpf("123.456.789-01", "chave-secreta-A")
    token_raw = pseudonymize_cpf("12345678901", "chave-secreta-A")
    token_other_key = pseudonymize_cpf("123.456.789-01", "chave-secreta-B")

    assert len(token_formatted) == 64
    assert token_formatted == token_raw
    assert token_formatted != token_other_key
    assert "12345678901" not in token_formatted


def test_generalization_age_brackets() -> None:
    ref = date(2026, 6, 15)
    assert generalize_age_bracket(date(2012, 1, 1), ref) == "0-17"
    assert generalize_age_bracket(date(2000, 1, 1), ref) == "18-29"
    assert generalize_age_bracket(date(1990, 1, 1), ref) == "30-44"
    assert generalize_age_bracket(date(1975, 1, 1), ref) == "45-59"
    assert generalize_age_bracket(date(1955, 1, 1), ref) == "60+"


def test_silver_age_brackets_and_referential_integrity(con: duckdb.DuckDBPyConnection) -> None:
    bronze_count = con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(BRONZE_PII)]).fetchone()[0]
    silver_count, invalid_brackets, distinct_mun, invalid_tokens = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE faixa_etaria NOT IN ('0-17', '18-29', '30-44', '45-59', '60+') OR faixa_etaria IS NULL),
            COUNT(DISTINCT codigo_ibge),
            COUNT(*) FILTER (WHERE cidadao_token_hmac IS NULL OR LENGTH(cidadao_token_hmac) <> 64)
        FROM read_parquet(?)
        """,
        [str(SILVER_ANON)],
    ).fetchone()

    orphans = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?) f
        LEFT JOIN read_parquet(?) d ON f.codigo_ibge = d.codigo_ibge
        WHERE d.codigo_ibge IS NULL
        """,
        [str(SILVER_ANON), str(SILVER_DIM)],
    ).fetchone()[0]

    assert silver_count == bronze_count
    assert invalid_brackets == 0
    assert distinct_mun == 75
    assert invalid_tokens == 0
    assert orphans == 0


def test_gold_k_anonymity_strict_enforcement(con: duckdb.DuckDBPyConnection) -> None:
    (
        total_cells,
        suppressed_cells,
        leaked_small_cells,
        bad_suppressed_rows,
    ) = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE suprimido_lgpd = TRUE),
            COUNT(*) FILTER (
                WHERE suprimido_lgpd = FALSE
                  AND (cidadaos_unicos IS NULL OR cidadaos_unicos < ?)
            ),
            COUNT(*) FILTER (
                WHERE suprimido_lgpd = TRUE
                  AND (
                      cidadaos_unicos IS NOT NULL
                      OR total_solicitacoes IS NOT NULL
                      OR tempo_medio_atendimento_horas IS NOT NULL
                      OR taxa_conclusao_pct IS NOT NULL
                  )
            )
        FROM read_parquet(?)
        """,
        [K_ANONYMITY_THRESHOLD, str(GOLD_LGPD)],
    ).fetchone()

    assert total_cells > 0
    assert suppressed_cells > 0, "Esperava-se ao menos uma célula pequena suprimida para comprovar k-anonymity"
    assert leaked_small_cells == 0, "Vazou célula divulgada com menos de k cidadãos únicos!"
    assert bad_suppressed_rows == 0, "Célula marcada como suprimida ainda expõe métricas numéricas!"
