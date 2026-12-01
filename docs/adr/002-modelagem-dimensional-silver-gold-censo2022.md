# ADR 002: Modelagem Dimensional na Silver e Visões Analíticas na Gold com DuckDB (Censo 2022 / IBGE)

- **Status:** Aceito
- **Data:** 2026-12-01
- **Responsáveis:** Arquiteto de Soluções (Decisão) / Engenheiro de Dados Sênior (Implementação)
- **Sprint:** Sprint 2 — Ciclo Completo Bronze → Silver → Gold com Censo Demográfico 2022 (UF 28)

---

## 1. Contexto

Na Sprint 1 ([ADR 001](./001-arquitetura-medalhao-parquet-duckdb.md)), estabelecemos a fundação do Lakehouse e ingerimos a tabela-mãe oficial dos 75 municípios de Sergipe na camada Bronze. Para concretizar o ciclo completo da Arquitetura Medalhão (`Bronze → Silver → Gold`), precisamos:

1. Ingerir uma segunda fonte oficial de dados municipais (Censo Demográfico 2022 do IBGE — Tabela SIDRA `4714`: população residente, área territorial e densidade demográfica).
2. Definir como os dados serão limpos, tipados e modelados na camada **Silver**.
3. Construir tabelas analíticas prontas para decisão pública na camada **Gold**, garantindo integridade referencial e reconciliação numérica entre camadas.

---

## 2. Decisão Arquitetural

Adotamos quatro decisões estruturais para as camadas Silver e Gold:

1. **Separação rígida entre captura bruta (Bronze) e tipagem/limpeza (Silver):**
   - `src/ingestion/ingest_ibge_censo2022_se.py` grava `data/bronze/ibge_censo2022_populacao_se.parquet` em formato vertical `(codigo_ibge, variavel_id, periodo)` preservando o valor textual bruto (`valor_raw`), payload JSON (`_raw_json`) e linhagem (`_ingested_at_utc`, `_source_url`).
   - A sanitização de símbolos especiais do SIDRA (`-`, `..`, `...`, `X`), conversão de tipos numéricos e pivoteamento acontecem exclusivamente na camada Silver.
2. **Modelagem Dimensional (Star Schema) na camada Silver:**
   - `data/silver/dim_municipios_se.parquet` (**Tabela Dimensão**): cadastro padronizado e deduplicado dos 75 municípios com `codigo_ibge` como chave primária e `nome_normalizado` (maiúsculas sem acentos via `strip_accents`).
   - `data/silver/fato_censo2022_demografia_se.parquet` (**Tabela Fato**): métricas demográficas tipadas (`populacao_residente` BIGINT, `area_km2` DOUBLE, `densidade_demografica` DOUBLE, `ano_censo = 2022`) referenciando `codigo_ibge`.
3. **Transformações em DuckDB SQL puro com escrita atômica:**
   - `src/transformation/build_silver_layer.py` e `src/transformation/build_gold_layer.py` executam `COPY (<SELECT>) TO '<tmp>' (FORMAT PARQUET, COMPRESSION SNAPPY)` seguidos de `os.replace`, garantindo idempotência e evitando arquivos parciais.
4. **Visões analíticas desnormalizadas e matematicamente corretas na Gold:**
   - `data/gold/agg_demografia_regiao_imediata_se.parquet`: agregação por Região Imediata utilizando **densidade demográfica ponderada** (`SUM(populacao) / SUM(area_km2)`) em vez de média simples, além de participação percentual estadual.
   - `data/gold/ranking_municipios_populacao_se.parquet`: ranking estadual dos 75 municípios com *Window Functions* (`RANK()` e curva acumulada `SUM(...) OVER (...)`).

---

## 3. Alternativas Consideradas

### Motor de transformação Silver/Gold
- **`pandas` em memória:** descartado por exigir carregamento completo em RAM, maior verbosidade para *window functions* e por introduzir dependência adicional desnecessária diante do DuckDB já adotado no ADR 001.
- **`dbt-duckdb` já na Sprint 2:** descartado temporariamente para evitar sobrecarga conceitual/ferramental enquanto consolidamos a modelagem dimensional. Como toda a lógica já foi escrita em SQL padrão, a futura migração para modelos `dbt` será direta.

### Modelagem da Silver
- **One Big Table (OBT) na Silver:** descartada porque duplicaria atributos cadastrais dos municípios a cada nova fonte pública incorporada (saúde, educação, orçamento, segurança). A desnormalização foi concentrada apenas na camada **Gold**, onde o objetivo é facilitar consumo de BI.

### Limpeza durante a ingestão
- **Converter tipos e pivotar já no script de ingestão:** descartado porque falhas ou símbolos inesperados da API derrubariam a captura bruta ou causariam perda silenciosa de informação, impedindo reprocessamento local a partir da Bronze.

---

## 4. Trade-offs e Caminho de Evolução (Escala Governo de Sergipe)

| Dimensão | Limitação na arquitetura atual (Sprint 2) | Evolução necessária em escala estadual |
| :--- | :--- | :--- |
| **Estratégia de carga** | Reprocessamento *full* (sobrescrita integral) em Silver e Gold — excelente para 75 linhas, mas inviável para fatos transacionais com milhões de linhas/mês (ex.: SEFAZ/SES). | Migrar para **cargas incrementais**, particionamento por competência/data e **Apache Iceberg / Delta Lake**. |
| **Histórico de dimensões** | `dim_municipios_se` reflete apenas o estado atual (SCD Tipo 1); alterações de nome, região ou emancipação sobrescrevem o passado. | Implementar **SCD Tipo 2** (`valido_de`, `valido_ate`, `registro_ativo`) em dimensões sujeitas a auditoria histórica. |
| **Grafo de dependências** | Execução sequencial manual de scripts Python (`ingest` → `silver` → `gold`), sem detecção automática de dependências nem reexecução parcial. | Adotar **dbt** (DAG de modelos SQL + testes declarativos) integrado a um orquestrador (**Dagster** ou **Airflow**). |
| **Qualidade contínua** | Script de validação rodado sob demanda no terminal local. | Integrar validações e testes unitários em pipeline de **CI/CD** (GitHub Actions) e alertas de observabilidade. |

---

## 5. Validação Realizada (Evidência da Sprint 2)

O fluxo completo (`ingest_ibge_censo2022_se.py` → `build_silver_layer.py` → `build_gold_layer.py` → `validate_silver_gold_censo2022.py`) foi executado e validado com **14/14 checagens aprovadas** e reexecução idempotente confirmada:

- **Bronze:** `data/bronze/ibge_censo2022_populacao_se.parquet` — **225 linhas** (75 municípios × 3 variáveis).
- **Silver:** `dim_municipios_se.parquet` (**75 linhas**) e `fato_censo2022_demografia_se.parquet` (**75 linhas**), com **0 órfãos** na integridade referencial bidirecional e **0 métricas nulas ou ≤ 0**.
- **Gold & Reconciliação:** população total reconciliada em **2.210.004 habitantes** (diferença Silver − Gold = `0`), 75 municípios preservados e participação acumulada fechando em **100,00%**.

### Resumo Gold — Demografia de Sergipe por Região Imediata (Censo 2022)
| Região Imediata | Municípios | População | Área (km²) | Densidade Ponderada (hab/km²) | % Estado |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Aracaju | 20 | 1.153.038 | 4.303,06 | 267,96 | 52,17% |
| Lagarto | 6 | 255.448 | 3.773,28 | 67,70 | 11,56% |
| Itabaiana | 14 | 252.041 | 3.144,93 | 80,14 | 11,40% |
| Estância | 10 | 231.300 | 2.879,37 | 80,33 | 10,47% |
| Nossa Senhora da Glória | 9 | 170.047 | 5.444,31 | 31,23 | 7,69% |
| Propriá | 16 | 148.130 | 2.393,24 | 61,90 | 6,70% |
| **TOTAL SERGIPE** | **75** | **2.210.004** | **21.938,19** | **100,74** | **100,00%** |
