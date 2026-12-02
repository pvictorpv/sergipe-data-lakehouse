# ADR 003: Territórios de Planejamento (SEPLAN), Integração Multi-Fonte (Educação + PIB) e Contratos de Dados com `pytest`

- **Status:** Aceito
- **Data:** 2026-12-01
- **Responsáveis:** Arquiteto de Soluções (Decisão) / Engenheiro de Dados Sênior (Implementação)
- **Sprint:** Sprint 3 — Etapa 3A (Objetivo 9 da EGD 2026–2027 / Decreto nº 1.313/2025)

---

## 1. Contexto

Alinhado ao **Objetivo 9 da Estratégia de Governo Digital de Sergipe (Decreto nº 1.313/2025)**, o Lakehouse precisa evoluir de uma base puramente demográfica para uma plataforma de **inteligência intersetorial** que fale a língua do planejamento estadual.

Nesta Etapa 3A, enfrentamos três desafios reais de Engenharia de Dados:
1. Enriquecer a tabela-mãe de municípios do IBGE com os **8 Territórios de Planejamento oficiais de Sergipe** (Decreto Estadual nº 24.338/2007 — SEPLAN).
2. Integrar duas novas fontes oficiais via API — **Educação** (Taxa de Alfabetização — Censo 2022, Tabela SIDRA `9543`) e **Economia** (PIB dos Municípios — Tabela SIDRA `5938`) — ligadas à mesma dimensão conformada (`codigo_ibge`).
3. Substituir checagens ad-hoc por uma suíte automatizada de contratos de dados com **`pytest`**.

---

## 2. Decisão Arquitetural

1. **Seed versionado em Git para regras institucionais (`seeds/territorios_planejamento_se.csv`):**
   - Mapeia os 75 códigos IBGE aos 8 territórios oficiais da SEPLAN com coluna de rastreabilidade normativa (`norma_referencia`).
   - Incorporado à `data/silver/dim_municipios_se.parquet` via `LEFT JOIN` na Silver, transformando-a em uma **Dimensão Conformada** para todas as tabelas fato do estado.
2. **Série multi-ano no PIB Municipal (`2021–2023`) com transparência temporal explícita:**
   - Durante a validação inicial com `pytest`, detectamos que a Tabela `5938` do IBGE divulga o **PIB Total (variável `37`)** até `2023`, mas retorna o símbolo sentinela `'...'` (não divulgado) na abertura setorial de VAB (`513`, `517`, `525`, `6575`) para `2022` e `2023`, mantendo a abertura setorial completa disponível em **`2021`**.
   - Decidimos ingerir a série `2021|2022|2023` em uma única chamada (1.350 linhas na Bronze → 225 linhas na Silver `fato_pib_municipios_se.parquet`).
   - Na camada Gold (`agg_territorios_planejamento_se.parquet`), expomos colunas explícitas de ano de referência (`ano_censo_populacao = 2022`, `ano_alfabetizacao = 2022`, `ano_pib = 2023`, `ano_vab_setorial = 2021`), usando `2023` para PIB Total e PIB per capita, `2021→2023` para crescimento nominal e `2021` para dependência da Administração Pública.
3. **Contratos de dados automatizados com `pytest` (`tests/test_lakehouse_quality.py`):**
   - Valida existência dos artefatos, 75 municípios exatos, 8 territórios sem nulos, integridade referencial bidirecional de todas as fatos (`fato_censo2022`, `fato_educacao_alfabetizacao`, `fato_pib_municipios`), faixas válidas de domínio e reconciliação Silver → Gold.

---

## 3. Alternativas Consideradas

- **Hardcode de Territórios em `CASE WHEN` no SQL:** descartado por misturar dado cadastral com lógica de transformação e dificultar auditoria em revisões de código.
- **Descartar a abertura setorial de VAB ou congelar todo o PIB em 2021:** descartado; manter a série `2021–2023` na Silver com metadados explícitos de ano na Gold preserva tanto o dado mais recente de PIB (`2023`) quanto a visão estrutural de dependência da Administração Pública (`2021`) sem mascarar a defasagem temporal.
- **Great Expectations nesta etapa:** descartado por overhead operacional desproporcional ao porte atual; `pytest` + DuckDB oferece validação rápida (`< 1s`) e pronta para CI/CD no GitHub Actions.

---

## 4. Trade-offs e Caminho de Evolução (Escala Governo de Sergipe)

| Dimensão | Limitação atual (Etapa 3A) | Evolução em escala estadual |
| :--- | :--- | :--- |
| **Cadastros de referência (`seeds/`)** | Ideal para 8 territórios estáticos, mas inadequado para cadastros que mudam com frequência (escolas, unidades de saúde, órgãos). | Consumir cadastros vivos de um serviço central de **MDM (*Master Data Management*)** da SEPLAN/SEAD. |
| **Desalinhamento temporal** | Cruzamento de PIB `2023` com População Censo `2022` (estimativa oficial mais precisa) gera leve aproximação no PIB per capita. | Incorporar projeções/estimativas anuais de população do IBGE alinhadas ao mesmo exercício fiscal do PIB. |
| **Momento da validação** | `pytest` roda após a gravação na Silver/Gold. | Adotar padrão **Write-Audit-Publish (WAP)** com branches de dados (Iceberg/Nessie ou LakeFS) para bloquear publicação de dados inválidos. |

---

## 5. Validação Realizada e Evidências (Etapa 3A)

- **Bronze:**
  - `ibge_censo2022_alfabetizacao_se.parquet`: **75 linhas** (Tabela `9543`, variável `2513`, recortes totais).
  - `ibge_pib_municipios_se.parquet`: **1.350 linhas** (Tabela `5938`, 75 municípios × 6 variáveis × 3 anos `2021–2023`).
- **Silver:** `dim_municipios_se` (75), `fato_censo2022_demografia_se` (75), `fato_educacao_alfabetizacao_se` (75) e `fato_pib_municipios_se` (225).
- **Testes automatizados:** `pytest -v` — **8/8 testes aprovados** em `0,45s`.

### Panorama Gold — 8 Territórios de Planejamento de Sergipe (SEPLAN)
| Território de Planejamento | Munic. | População (2022) | PIB 2023 (R\$ milhões) | % PIB SE | PIB per Capita (R\$) | Cresc. PIB 21–23 | Dep. Adm. Pública (2021) | Alfabetização 15+ (2022) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Grande Aracaju | 9 | 1.026.155 | 31.005,7 | 50,98% | 30.215,46 | +10,21% | 23,82% | 92,95% |
| Agreste Central Sergipano | 14 | 252.041 | 6.604,7 | 10,86% | 26.204,83 | +42,01% | 34,52% | 80,92% |
| Alto Sertão Sergipano | 7 | 159.761 | 6.088,3 | 10,01% | 38.108,81 | +22,79% | 20,46% | 76,89% |
| Sul Sergipano | 11 | 251.579 | 5.510,7 | 9,06% | 21.904,52 | +17,91% | 38,18% | 80,55% |
| Centro-Sul Sergipano | 5 | 235.169 | 5.061,4 | 8,32% | 21.522,33 | +29,92% | 37,06% | 80,12% |
| Leste Sergipano | 9 | 98.063 | 2.708,1 | 4,45% | 27.616,15 | +12,53% | 34,85% | 83,44% |
| Baixo São Francisco | 14 | 121.731 | 2.441,8 | 4,02% | 20.059,25 | +17,77% | 43,43% | 80,49% |
| Médio Sertão Sergipano | 6 | 65.505 | 1.395,9 | 2,30% | 21.309,43 | +30,44% | 41,71% | 77,88% |
