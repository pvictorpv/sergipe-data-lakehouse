"""Motor de Privacidade LGPD by Design (Diretriz 5.3.3 da EGD Sergipe).

Aplica 4 camadas de proteção da LGPD (Lei nº 13.709/2018) sobre dados da Bronze Restrita:
1. Supressão de identificadores diretos (nome, CPF aberto, e-mail, telefone, bairro, data de nascimento).
2. Pseudonimização criptográfica do CPF via HMAC-SHA256 com chave secreta externa (LGPD_HMAC_SECRET).
3. Generalização da data de nascimento em faixas etárias ('0-17', '18-29', '30-44', '45-59', '60+').
4. Agregação Gold com garantia de k-anonymity (k >= 5): células com menos de 5 cidadãos únicos
   têm suas métricas suprimidas (NULL + flag suprimido_lgpd = TRUE) para impedir reidentificação indireta.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import os
import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_PII_INPUT = (
    PROJECT_ROOT / "data" / "bronze" / "pii_restricted" / "servicos_digitais_sintetico_se.parquet"
)
SILVER_DIM_MUNICIPIOS = PROJECT_ROOT / "data" / "silver" / "dim_municipios_se.parquet"
SILVER_OUTPUT = PROJECT_ROOT / "data" / "silver" / "fato_servicos_digitais_anonimizado_se.parquet"
GOLD_OUTPUT = PROJECT_ROOT / "data" / "gold" / "agg_servicos_digitais_territorio_se.parquet"

ENV_SECRET_NAME = "LGPD_HMAC_SECRET"
DEV_FALLBACK_SECRET = "dev-only-sergipe-lakehouse-lgpd-salt-change-in-prod"
K_ANONYMITY_THRESHOLD = 5

SILVER_PRIVACY_SCHEMA = pa.schema(
    [
        ("protocolo_id", pa.string()),
        ("data_solicitacao", pa.string()),
        ("codigo_ibge", pa.int64()),
        ("cidadao_token_hmac", pa.string()),
        ("faixa_etaria", pa.string()),
        ("area_servico", pa.string()),
        ("canal_atendimento", pa.string()),
        ("status_solicitacao", pa.string()),
        ("tempo_atendimento_horas", pa.float64()),
        ("_is_synthetic", pa.bool_()),
        ("_lgpd_protecao_aplicada", pa.string()),
        ("_silver_processed_at_utc", pa.timestamp("us", tz="UTC")),
    ]
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def get_hmac_secret() -> str:
    """Lê a chave secreta HMAC da variável de ambiente; usa fallback explícito apenas em dev local."""
    secret = os.environ.get(ENV_SECRET_NAME)
    if secret and secret.strip():
        return secret.strip()

    logger.warning(
        "Variável de ambiente %s não definida; usando chave de desenvolvimento local "
        "(em produção, injetar via KMS/Vault).",
        ENV_SECRET_NAME,
    )
    return DEV_FALLBACK_SECRET


def pseudonymize_cpf(cpf: str, secret_key: str) -> str:
    """Converte um CPF em token irreversível HMAC-SHA256 normalizando apenas os 11 dígitos."""
    digits = re.sub(r"\D", "", cpf or "")
    if len(digits) != 11:
        raise ValueError(f"CPF inválido para pseudonimização (esperados 11 dígitos, recebidos {len(digits)}).")

    return hmac.new(
        key=secret_key.encode("utf-8"),
        msg=digits.encode("utf-8"),
        digestmod=hashlib.sha256,
    ).hexdigest()


def generalize_age_bracket(birth_date: date, reference_date: date) -> str:
    """Generaliza data de nascimento exata em faixa etária ampla para mitigar reidentificação."""
    age = (
        reference_date.year
        - birth_date.year
        - ((reference_date.month, reference_date.day) < (birth_date.month, birth_date.day))
    )
    if age < 18:
        return "0-17"
    if age <= 29:
        return "18-29"
    if age <= 44:
        return "30-44"
    if age <= 59:
        return "45-59"
    return "60+"


def _sql_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def build_silver_pseudonymized(secret_key: str) -> int:
    """Aplica supressão de PII, pseudonimização HMAC-SHA256 e generalização gravando na Silver."""
    if not BRONZE_PII_INPUT.exists():
        raise FileNotFoundError(f"Arquivo Bronze Restrito não encontrado: {BRONZE_PII_INPUT}")

    con = duckdb.connect(database=":memory:")
    try:
        rows = con.execute(
            """
            SELECT
                protocolo_id,
                data_solicitacao,
                codigo_ibge,
                cpf,
                data_nascimento,
                area_servico,
                canal_atendimento,
                status_solicitacao,
                tempo_atendimento_horas,
                _is_synthetic
            FROM read_parquet(?)
            ORDER BY protocolo_id ASC
            """,
            [str(BRONZE_PII_INPUT)],
        ).fetchall()
    finally:
        con.close()

    processed_at = datetime.now(timezone.utc)
    silver_records: list[dict[str, Any]] = []

    for (
        protocolo_id,
        data_solicitacao_str,
        codigo_ibge,
        cpf,
        data_nascimento_str,
        area_servico,
        canal_atendimento,
        status_solicitacao,
        tempo_horas,
        is_synthetic,
    ) in rows:
        req_date = date.fromisoformat(data_solicitacao_str)
        birth_date = date.fromisoformat(data_nascimento_str)

        silver_records.append(
            {
                "protocolo_id": protocolo_id,
                "data_solicitacao": data_solicitacao_str,
                "codigo_ibge": int(codigo_ibge),
                "cidadao_token_hmac": pseudonymize_cpf(cpf, secret_key),
                "faixa_etaria": generalize_age_bracket(birth_date, req_date),
                "area_servico": area_servico,
                "canal_atendimento": canal_atendimento,
                "status_solicitacao": status_solicitacao,
                "tempo_atendimento_horas": float(tempo_horas),
                "_is_synthetic": bool(is_synthetic),
                "_lgpd_protecao_aplicada": "supressao_pii+hmac_sha256+generalizacao_faixa_etaria",
                "_silver_processed_at_utc": processed_at,
            }
        )

    SILVER_OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    temp_path = SILVER_OUTPUT.with_suffix(SILVER_OUTPUT.suffix + ".tmp")
    table = pa.Table.from_pylist(silver_records, schema=SILVER_PRIVACY_SCHEMA)
    try:
        pq.write_table(table, temp_path, compression="snappy")
        os.replace(temp_path, SILVER_OUTPUT)
    except Exception:
        if temp_path.exists():
            temp_path.unlink(missing_ok=True)
        raise

    logger.info(
        "Silver LGPD (pseudonimizada e generalizada) gravada: %s (%d linhas)",
        SILVER_OUTPUT,
        table.num_rows,
    )
    return table.num_rows


def build_gold_k_anonymous() -> tuple[int, int]:
    """Agrega serviços digitais por Território SEPLAN × Área × Faixa Etária aplicando k-anonymity (k >= 5)."""
    for required in (SILVER_OUTPUT, SILVER_DIM_MUNICIPIOS):
        if not required.exists():
            raise FileNotFoundError(f"Arquivo Silver necessário não encontrado: {required}")

    GOLD_OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    temp_path = GOLD_OUTPUT.with_suffix(GOLD_OUTPUT.suffix + ".tmp")

    con = duckdb.connect(database=":memory:")
    try:
        copy_sql = f"""
            COPY (
                WITH agrupado AS (
                    SELECT
                        d.territorio_planejamento,
                        f.area_servico,
                        f.faixa_etaria,
                        CAST(COUNT(DISTINCT f.cidadao_token_hmac) AS BIGINT) AS cidadaos_unicos_raw,
                        CAST(COUNT(*) AS BIGINT) AS total_solicitacoes_raw,
                        ROUND(AVG(f.tempo_atendimento_horas), 2) AS tempo_medio_raw,
                        ROUND(
                            100.0 * COUNT(*) FILTER (WHERE f.status_solicitacao = 'Concluída') / COUNT(*),
                            2
                        ) AS taxa_conclusao_raw
                    FROM read_parquet('{_sql_path(SILVER_OUTPUT)}') f
                    INNER JOIN read_parquet('{_sql_path(SILVER_DIM_MUNICIPIOS)}') d
                        ON f.codigo_ibge = d.codigo_ibge
                    GROUP BY d.territorio_planejamento, f.area_servico, f.faixa_etaria
                )
                SELECT
                    territorio_planejamento,
                    area_servico,
                    faixa_etaria,
                    (cidadaos_unicos_raw < {K_ANONYMITY_THRESHOLD}) AS suprimido_lgpd,
                    CAST({K_ANONYMITY_THRESHOLD} AS INTEGER) AS k_minimo_aplicado,
                    CASE
                        WHEN cidadaos_unicos_raw < {K_ANONYMITY_THRESHOLD} THEN NULL
                        ELSE cidadaos_unicos_raw
                    END AS cidadaos_unicos,
                    CASE
                        WHEN cidadaos_unicos_raw < {K_ANONYMITY_THRESHOLD} THEN NULL
                        ELSE total_solicitacoes_raw
                    END AS total_solicitacoes,
                    CASE
                        WHEN cidadaos_unicos_raw < {K_ANONYMITY_THRESHOLD} THEN NULL
                        ELSE tempo_medio_raw
                    END AS tempo_medio_atendimento_horas,
                    CASE
                        WHEN cidadaos_unicos_raw < {K_ANONYMITY_THRESHOLD} THEN NULL
                        ELSE taxa_conclusao_raw
                    END AS taxa_conclusao_pct,
                    TRUE AS _is_synthetic,
                    CURRENT_TIMESTAMP AS _gold_processed_at_utc
                FROM agrupado
                ORDER BY territorio_planejamento ASC, area_servico ASC, faixa_etaria ASC
            ) TO '{_sql_path(temp_path)}'
            (FORMAT PARQUET, COMPRESSION SNAPPY)
        """
        try:
            con.execute(copy_sql)
            os.replace(temp_path, GOLD_OUTPUT)
        except Exception:
            if temp_path.exists():
                temp_path.unlink(missing_ok=True)
            raise

        total_rows, suppressed_rows = con.execute(
            """
            SELECT
                COUNT(*),
                COUNT(*) FILTER (WHERE suprimido_lgpd = TRUE)
            FROM read_parquet(?)
            """,
            [str(GOLD_OUTPUT)],
        ).fetchone()
    finally:
        con.close()

    logger.info(
        "Gold LGPD (k-anonymity k>=%d) gravada: %s (%d células totais, %d suprimidas por privacidade)",
        K_ANONYMITY_THRESHOLD,
        GOLD_OUTPUT,
        total_rows,
        suppressed_rows,
    )
    return int(total_rows), int(suppressed_rows)


def run() -> None:
    secret_key = get_hmac_secret()
    build_silver_pseudonymized(secret_key)
    build_gold_k_anonymous()


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logger.exception("Falha no motor de privacidade LGPD: %s", exc)
        sys.exit(1)
