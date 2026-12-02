"""Gerador determinístico de dados sintéticos de Serviços Públicos Digitais de Sergipe.

Simula solicitações de cidadãos no portal 'Sergipe Digital' contendo dados pessoais (PII)
100% FICTÍCIOS para demonstração técnica da Diretriz 5.3.3 da EGD (LGPD by Design).

Salva em área segregada (Bronze Restrita, ignorada pelo Git):
    data/bronze/pii_restricted/servicos_digitais_sintetico_se.parquet
"""

from __future__ import annotations

import logging
import os
import random
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_DIM = PROJECT_ROOT / "data" / "silver" / "dim_municipios_se.parquet"
SILVER_CENSO = PROJECT_ROOT / "data" / "silver" / "fato_censo2022_demografia_se.parquet"
OUTPUT_PATH = PROJECT_ROOT / "data" / "bronze" / "pii_restricted" / "servicos_digitais_sintetico_se.parquet"

RANDOM_SEED = 42
TOTAL_CITIZENS = 1800
TOTAL_REQUESTS = 3000
REFERENCE_YEAR = 2026

FIRST_NAMES = [
    "Maria", "José", "Ana", "João", "Antônio", "Francisca", "Carlos", "Paulo",
    "Lucas", "Mariana", "Fernanda", "Rafael", "Juliana", "Gabriel", "Camila",
    "Bruno", "Patrícia", "Rodrigo", "Aline", "Matheus",
]
LAST_NAMES = [
    "Silva", "Santos", "Oliveira", "Souza", "Lima", "Ferreira", "Costa",
    "Rodrigues", "Almeida", "Nascimento", "Araújo", "Melo", "Barbosa",
    "Ribeiro", "Carvalho", "Gomes", "Martins", "Rocha", "Menezes", "Andrade",
]
BAIRROS = [
    "Centro", "Siqueira Campos", "Atalaia", "Jardins", "Farolândia",
    "Luzia", "São José", "Industrial", "Bugio", "Ponto Novo",
    "Zona Rural", "Conjunto Augusto Franco", "Santa Maria",
]
AREAS_SERVICO = [
    ("Saúde", 0.30),
    ("Documentação Digital", 0.28),
    ("Educação", 0.20),
    ("Assistência Social", 0.14),
    ("Tributos e Finanças", 0.08),
]
CANAIS = [
    ("Portal Sergipe Digital", 0.55),
    ("App Mobile", 0.30),
    ("CEAC Presencial", 0.15),
]
STATUS_LIST = [
    ("Concluída", 0.78),
    ("Em Análise", 0.14),
    ("Pendente de Documento", 0.08),
]

BRONZE_PII_SCHEMA = pa.schema(
    [
        ("protocolo_id", pa.string()),
        ("data_solicitacao", pa.string()),
        ("codigo_ibge", pa.int64()),
        ("area_servico", pa.string()),
        ("canal_atendimento", pa.string()),
        ("status_solicitacao", pa.string()),
        ("tempo_atendimento_horas", pa.float64()),
        # Colunas PII sintéticas (proibidas na Silver e na Gold)
        ("nome_cidadao", pa.string()),
        ("cpf", pa.string()),
        ("email", pa.string()),
        ("telefone", pa.string()),
        ("data_nascimento", pa.string()),
        ("bairro", pa.string()),
        # Metadados de governança e linhagem
        ("_is_synthetic", pa.bool_()),
        ("_source_system", pa.string()),
        ("_ingested_at_utc", pa.timestamp("us", tz="UTC")),
    ]
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def _load_municipios_weights() -> tuple[list[int], list[float]]:
    for required in (SILVER_DIM, SILVER_CENSO):
        if not required.exists():
            raise FileNotFoundError(f"Arquivo Silver necessário não encontrado: {required}")

    con = duckdb.connect(database=":memory:")
    try:
        rows = con.execute(
            """
            SELECT d.codigo_ibge, c.populacao_residente
            FROM read_parquet(?) d
            INNER JOIN read_parquet(?) c ON d.codigo_ibge = c.codigo_ibge
            ORDER BY d.codigo_ibge ASC
            """,
            [str(SILVER_DIM), str(SILVER_CENSO)],
        ).fetchall()
    finally:
        con.close()

    codigos = [int(r[0]) for r in rows]
    pesos = [float(r[1]) for r in rows]
    return codigos, pesos


def _format_synthetic_cpf(rng: random.Random) -> str:
    """Gera um CPF sintético com dígitos verificadores no formato 000.000.000-00."""
    digits = [rng.randint(0, 9) for _ in range(9)]
    # Evita sequências repetidas triviais
    if len(set(digits)) == 1:
        digits[-1] = (digits[-1] + 1) % 10

    s1 = sum(d * w for d, w in zip(digits, range(10, 1, -1)))
    dv1 = (s1 * 10 % 11) % 10
    digits.append(dv1)

    s2 = sum(d * w for d, w in zip(digits, range(11, 1, -1)))
    dv2 = (s2 * 10 % 11) % 10
    digits.append(dv2)

    raw = "".join(str(d) for d in digits)
    return f"{raw[:3]}.{raw[3:6]}.{raw[6:9]}-{raw[9:]}"


def _sample_birth_date(rng: random.Random) -> date:
    """Gera data de nascimento sintética com distribuição realista (poucos menores e idosos)."""
    bracket = rng.choices(
        [(10, 17), (18, 29), (30, 44), (45, 59), (60, 82)],
        weights=[0.04, 0.28, 0.34, 0.22, 0.12],
        k=1,
    )[0]
    age = rng.randint(bracket[0], bracket[1])
    day_offset = rng.randint(0, 364)
    return date(REFERENCE_YEAR - age, 1, 1) + timedelta(days=day_offset)


def generate_synthetic_records() -> list[dict[str, Any]]:
    """Gera base sintética reproduzível cobrindo todos os 75 municípios de Sergipe."""
    rng = random.Random(RANDOM_SEED)
    codigos, pesos = _load_municipios_weights()
    ingested_at = datetime.now(timezone.utc)

    # 1. Gera pool de cidadãos fictícios garantindo cobertura dos 75 municípios
    citizens: list[dict[str, Any]] = []
    used_cpfs: set[str] = set()

    citizen_municipios: list[int] = []
    for codigo in codigos:
        citizen_municipios.extend([codigo, codigo])  # Pelo menos 2 cidadãos por município
    remaining = TOTAL_CITIZENS - len(citizen_municipios)
    citizen_municipios.extend(rng.choices(codigos, weights=pesos, k=remaining))

    for idx, codigo_ibge in enumerate(citizen_municipios, start=1):
        cpf = _format_synthetic_cpf(rng)
        while cpf in used_cpfs:
            cpf = _format_synthetic_cpf(rng)
        used_cpfs.add(cpf)

        first = rng.choice(FIRST_NAMES)
        last1 = rng.choice(LAST_NAMES)
        last2 = rng.choice(LAST_NAMES)
        full_name = f"{first} {last1} {last2}"
        # Domínio .invalid reservado pela RFC 2606 (nunca existe na internet real)
        email = f"{first.lower()}.{last1.lower()}.{idx}@sergipe.sintetico.invalid"
        telefone = f"(79) 9{rng.randint(8000, 9999)}-{rng.randint(1000, 9999)}"
        birth_date = _sample_birth_date(rng)

        citizens.append(
            {
                "codigo_ibge": codigo_ibge,
                "nome_cidadao": full_name,
                "cpf": cpf,
                "email": email,
                "telefone": telefone,
                "data_nascimento": birth_date.isoformat(),
                "bairro": rng.choice(BAIRROS),
            }
        )

    # 2. Gera solicitações (alguns cidadãos abrem mais de 1 protocolo ao longo do ano)
    area_names, area_weights = zip(*AREAS_SERVICO)
    canal_names, canal_weights = zip(*CANAIS)
    status_names, status_weights = zip(*STATUS_LIST)

    start_date = date(REFERENCE_YEAR, 1, 1)
    records: list[dict[str, Any]] = []

    # Garante que todos os 75 municípios tenham ao menos 1 solicitação
    chosen_citizens = list(citizens[: len(codigos)])
    chosen_citizens.extend(rng.choices(citizens, k=TOTAL_REQUESTS - len(chosen_citizens)))

    for seq, citizen in enumerate(chosen_citizens, start=1):
        req_date = start_date + timedelta(days=rng.randint(0, 330))
        area = rng.choices(area_names, weights=area_weights, k=1)[0]
        canal = rng.choices(canal_names, weights=canal_weights, k=1)[0]
        status = rng.choices(status_names, weights=status_weights, k=1)[0]

        base_hours = {"Portal Sergipe Digital": 18.0, "App Mobile": 14.0, "CEAC Presencial": 42.0}[canal]
        tempo_horas = round(max(1.0, rng.gauss(base_hours, base_hours * 0.35)), 2)

        records.append(
            {
                "protocolo_id": f"SE-{REFERENCE_YEAR}-{seq:06d}",
                "data_solicitacao": req_date.isoformat(),
                "codigo_ibge": citizen["codigo_ibge"],
                "area_servico": area,
                "canal_atendimento": canal,
                "status_solicitacao": status,
                "tempo_atendimento_horas": tempo_horas,
                "nome_cidadao": citizen["nome_cidadao"],
                "cpf": citizen["cpf"],
                "email": citizen["email"],
                "telefone": citizen["telefone"],
                "data_nascimento": citizen["data_nascimento"],
                "bairro": citizen["bairro"],
                "_is_synthetic": True,
                "_source_system": "synthetic_sergipe_digital_v1",
                "_ingested_at_utc": ingested_at,
            }
        )

    records.sort(key=lambda r: r["protocolo_id"])
    return records


def write_parquet_atomic(records: list[dict[str, Any]], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output_path.with_suffix(output_path.suffix + ".tmp")

    table = pa.Table.from_pylist(records, schema=BRONZE_PII_SCHEMA)
    try:
        pq.write_table(table, temp_path, compression="snappy")
        os.replace(temp_path, output_path)
    except Exception:
        if temp_path.exists():
            temp_path.unlink(missing_ok=True)
        raise

    logger.info(
        "Base sintética PII (Bronze Restrita) gravada com sucesso: %s (%d linhas)",
        output_path,
        table.num_rows,
    )


def run() -> None:
    records = generate_synthetic_records()
    write_parquet_atomic(records, OUTPUT_PATH)


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        logger.exception("Falha ao gerar base sintética de serviços digitais: %s", exc)
        sys.exit(1)
