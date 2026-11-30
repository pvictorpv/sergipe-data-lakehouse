# ADR 001: Fundação do Data Lakehouse com Arquitetura Medalhão, Apache Parquet e DuckDB

- **Status:** Aceito
- **Data:** 2026-11-30
- **Responsáveis:** Arquiteto de Soluções (Decisão) / Engenheiro de Dados Sênior (Implementação)
- **Sprint:** Sprint 1 — Fundação do Lakehouse e Tabela-Mãe de Municípios de Sergipe (IBGE / UF 28)

---

## 1. Contexto

O projeto `sergipe-data-lakehouse` tem como objetivo construir uma fundação analítica moderna para dados públicos de Sergipe, começando pela tabela-mãe oficial dos 75 municípios sergipanos obtida via API de Localidades do IBGE (`https://servicodados.ibge.gov.br/api/v1/localidades/estados/28/municipios`).

Nesta fase inicial, precisamos de uma arquitetura que seja:
- **Simples de operar localmente**, sem infraestrutura pesada (clusters ou servidores de banco sempre ligados).
- **Confiável e reproduzível**, com contratos claros de qualidade, rastreabilidade de origem e proteção contra falhas transitórias de rede.
- **Evoluível**, utilizando padrões abertos que permitam migrar gradualmente para uma arquitetura em nuvem ou on-premise em escala estadual.

---

## 2. Decisão Arquitetural

Adotamos quatro pilares técnicos para a fundação do Lakehouse:

1. **Arquitetura Medalhão (`data/bronze`, `data/silver`, `data/gold`):**
   - **Bronze:** armazena os dados capturados diretamente da fonte externa com schema tipado, payload bruto (`_raw_json`) e metadados de linhagem (`_ingested_at_utc`, `_source_url`).
   - **Silver:** camada reservada para limpeza, padronização, deduplicação e conformidade entre fontes.
   - **Gold:** camada reservada para agregações, indicadores e tabelas prontas para consumo analítico/BI.
2. **Formato de armazenamento Apache Parquet (escrito via `pyarrow`):**
   - Formato colunar aberto, comprimido (`snappy`) e com schema explícito embutido no arquivo.
3. **Motor analítico embarcado DuckDB:**
   - Executa consultas SQL analíticas (OLAP) diretamente sobre arquivos `.parquet` sem necessidade de provisionar servidor ou carregar dados em banco intermediário.
4. **Ingestão resiliente e idempotente em Python (`requests` + `urllib3` + `pyarrow`):**
   - `timeout` explícito de conexão e leitura.
   - `retry` automático com backoff exponencial para erros transitórios de rede e códigos HTTP `429` e `5xx`.
   - Ordenação determinística por `codigo_ibge` e **escrita atômica** (gravação em arquivo temporário `.tmp` seguida de `os.replace`) para garantir idempotência e integridade do arquivo em reexecuções.

---

## 3. Alternativas Consideradas

### Organização de dados
- **Pasta plana sem camadas:** descartada por misturar dados crus com regras de negócio, dificultando reprocessamento e auditoria.
- **ETL direto para tabelas finais em banco relacional:** descartada por acoplar ingestão e transformação; se uma regra de negócio mudar, seria necessário consultar novamente a API externa.

### Formato de arquivo
- **CSV:** descartado por não preservar tipos de dados nativamente (ex.: código IBGE e timestamps), ocupar mais espaço e exigir leitura linha a linha.
- **JSON bruto em disco:** descartado por ser verboso, lento para consultas analíticas agregadas e sem schema rígido.

### Motor analítico
- **Apache Spark:** descartado nesta etapa por introduzir dependência de JVM, configuração complexa e overhead de inicialização desproporcional ao volume inicial.
- **PostgreSQL:** descartado para a camada de Lakehouse por exigir servidor ativo e etapa adicional de carga antes das validações analíticas sobre arquivos.

---

## 4. Trade-offs e Caminho de Evolução (Escala Governo de Sergipe)

A escolha atual maximiza velocidade de entrega, baixo custo e rigor técnico na fase de fundação, mas impõe trade-offs conhecidos caso o sistema escale para integrar múltiplas secretarias do Governo de Sergipe (SEFAZ, SES, SEDUC, SSP etc.):

| Dimensão | Limitação na arquitetura atual (Sprint 1) | Evolução necessária em escala estadual |
| :--- | :--- | :--- |
| **Armazenamento** | Disco local (`data/`, ignorado no Git) não oferece alta disponibilidade, versionamento nem acesso concorrente entre times. | Migrar a camada de arquivos para **Object Storage** (S3, GCS ou MinIO/Ceph on-premise). |
| **Formato de tabela** | Parquet puro sobrescrito integralmente não suporta transações ACID, múltiplos escritores simultâneos (multi-writer), *time-travel* nem cargas incrementais seguras em tabelas de milhões de linhas. | Adotar um **Open Table Format** (**Apache Iceberg** ou **Delta Lake**) sobre os arquivos Parquet. |
| **Computação e concorrência** | DuckDB opera em nó único; excelente até dezenas/centenas de GB, mas limitado para alta concorrência multiusuário e joins distribuídos de terabytes. | Introduzir engine distribuída (**Trino** ou **Apache Spark**) para workloads pesados e consumo concorrente de BI. |
| **Orquestração e governança** | Execução manual de scripts, sem agendamento, alertas, catálogo centralizado ou controle fino de acesso (LGPD/RBAC). | Adotar orquestrador (**Airflow** ou **Dagster**) e catálogo/governança (**OpenMetadata**, **Apache Polaris** ou equivalente). |

---

## 5. Validação Realizada (Evidência da Sprint 1)

A implementação foi executada e validada ponta a ponta com os seguintes artefatos:
- Ingestão: `src/ingestion/ingest_ibge_municipios_se.py` -> gera `data/bronze/ibge_municipios_se.parquet`.
- Validação: `src/transformation/validate_bronze_ibge_municipios.py` (DuckDB).
- Reexecução dupla validada para confirmar **idempotência** sem duplicação de registros.
- Controle de versão validado via `git status` confirmando que `data/` e `.venv/` permanecem ignorados pelo `.gitignore`.

### Resultado das checagens de qualidade (DuckDB)
- Total de municípios: **75** (esperado: 75) — **OK**
- Códigos IBGE únicos: **75** (esperado: 75) — **OK**
- Nomes nulos ou vazios: **0** (esperado: 0) — **OK**
- Metadados de linhagem (`_ingested_at_utc` e `_source_url`) nulos: **0** — **OK**

### Distribuição validada por Região Imediata (IBGE)
| ID | Região Imediata | Municípios |
| :--- | :--- | ---: |
| `280001` | Aracaju | 20 |
| `280003` | Propriá | 16 |
| `280004` | Itabaiana | 14 |
| `280002` | Estância | 10 |
| `280006` | Nossa Senhora da Glória | 9 |
| `280005` | Lagarto | 6 |
| **TOTAL** | | **75** |
