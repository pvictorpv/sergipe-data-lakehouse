# ADR 004: Integração CNES/DataSUS (Paginação + Chave 6→7 Dígitos) e Índice Sintético de Prioridade Social na Gold

- **Status:** Aceito
- **Data:** 2026-12-02
- **Responsáveis:** Arquiteto de Soluções (Decisão) / Engenheiro de Dados Sênior (Implementação)
- **Sprint:** Sprint 3 — Etapa 3B (Objetivo 9 + Eixo 4.4 da EGD 2026–2027 / Decreto nº 1.313/2025)

---

## 1. Contexto

Para completar o núcleo intersetorial da **Sprint 3** (Demografia + Educação + Economia + **Saúde Pública**) alinhado ao **Objetivo 9** e ao **Eixo 4.4 (transparência algorítmica)** da EGD de Sergipe, precisávamos:

1. Ingerir dados reais de estabelecimentos de saúde de Sergipe via API de Dados Abertos do Ministério da Saúde (**CNES/DataSUS**).
2. Resolver a incompatibilidade histórica de chaves entre **DataSUS (código IBGE de 6 dígitos)** e **IBGE (7 dígitos com dígito verificador)**.
3. Consolidar todas as fontes em um **Data Mart desnormalizado (*One Big Table*)** na camada Gold servindo como *Single Source of Truth* para a futura API FastAPI, Painel Streamlit e Copiloto de IA, com um **Índice Sintético de Prioridade Social** auditável e resistente a outliers econômicos.

---

## 2. Decisão Arquitetural

1. **Ingestão paginada resiliente (`src/ingestion/ingest_datasus_cnes_se.py`):**
   - Consome `https://apidadosabertos.saude.gov.br/cnes/estabelecimentos?codigo_uf=28&status=1`.
   - Em sondagem real da API, validamos que o teto efetivo do servidor é de **20 itens por página** e que `offset` opera como **deslocamento de linhas** (`0, 20, 40, ...`).
   - Aplicamos paginação iterativa incrementando `offset += len(batch)`, `timeout=(5, 30)`, retry com backoff exponencial (`429/5xx`), pausa gentil de `0,05s` entre páginas, trava de segurança `MAX_PAGES=1000`, deduplicação por `codigo_cnes`, preservação do payload bruto (`_raw_json`), linhagem (`_ingested_at_utc`, `_source_url`) e escrita atômica em `data/bronze/datasus_cnes_estabelecimentos_se.parquet`.
2. **Reconciliação de chaves 6 → 7 dígitos exclusivamente na Silver (`fato_saude_cnes_se.parquet`):**
   - A tradução ocorre via divisão inteira exata (`dim.codigo_ibge // 10 = cnes.codigo_municipio_raw`), evitando o bug de arredondamento da divisão de ponto flutuante (`/`).
   - A Silver agrega por município e exporta **sempre** com o `codigo_ibge` oficial de **7 dígitos**, isolando a peculiaridade do DataSUS para que camadas consumidoras nunca precisem tratá-la.
3. **Data Mart Gold desnormalizado (`mart_inteligencia_intersetorial_se.parquet`) + *Single Source of Truth*:**
   - Reúne os 75 municípios com todas as métricas de Demografia, Educação, Economia e Saúde em uma única tabela otimizada para consumo de API, BI e IA.
   - `agg_territorios_planejamento_se.parquet` passou a agregar diretamente a partir do Data Mart Gold, eliminando duplicação de `JOINs` e fórmulas entre tabelas Gold.
4. **Índice Sintético de Prioridade Social (0 a 100) com `LN(pib_per_capita)`:**
   - Normalização Min-Max invertida (maior nota = maior urgência de atenção estadual) com pesos explícitos e auditáveis:
     - **40% Educação:** `taxa_alfabetizacao_pct` (Censo 2022)
     - **30% Economia:** **`LN(pib_per_capita_reais)`** (PIB 2023 / População 2022 — mesma técnica logarítmica usada pela ONU no IDH para impedir que outliers como Canindé de São Francisco/Xingó comprimam os outros 74 municípios)
     - **30% Saúde:** `estabelecimentos_sus_por_10k_hab` (CNES ativo / População 2022)
   - Faixas de classificação explícitas: `Crítica` (`>= 70`), `Alta` (`>= 55`), `Moderada` (`>= 40`) e `Baixa` (`< 40`).

---

## 3. Alternativas Consideradas

- **Cruzar DataSUS e IBGE por nome do município:** descartado por fragilidade com acentos, apóstrofos (`Itaporanga d'Ajuda`) e variações ortográficas (`Graccho` vs. `Gracho`).
- **Min-Max linear no PIB per capita (sem `LN`):** descartado porque municípios com PIB industrial/energético fora da curva esticam a régua e distorcem o score econômico dos demais municípios.
- **Modelos de ML "caixa-preta" (PCA/K-Means) ou soma simples de rankings:** descartados porque ML dificulta explicabilidade em políticas públicas (Eixo 4.4 da EGD) e soma de rankings apaga a distância real entre municípios.
- **Manter `JOINs` em tempo real na API/Dashboard em vez de Data Mart Gold:** descartado para garantir *Single Source of Truth* e menor latência de consulta.

---

## 4. Trade-offs e Caminho de Evolução (Escala Governo de Sergipe)

| Dimensão | Limitação atual (Etapa 3B) | Evolução em escala estadual |
| :--- | :--- | :--- |
| **Paginação HTTP síncrona** | 275 páginas de 20 itens concluem em ~65s para Sergipe, mas não escalam para tabelas transacionais de milhões de atendimentos (SIA/SIH SUS). | Adotar ingestão assíncrona com checkpoint de retomada ou consumo de dumps/bulk files oficiais do DataSUS. |
| **Proxy de oferta de Saúde** | `estabelecimentos_sus_por_10k_hab` mede **capilaridade física**, mas não capacidade instalada (porte hospitalar/leitos/equipes). Por isso, Aracaju (`3,00` unid./10k hab., com grandes hospitais) aparece com capilaridade menor que pequenos municípios rurais com vários postos de saúde. | Enriquecer a Silver de Saúde com **leitos SUS**, **equipes de Saúde da Família (e-Gestor AB)** e **médicos por 10 mil hab.** |
| **Governança de pesos do índice** | Pesos fixos (40/30/30) no SQL para fins de protótipo auditável. | Parametrizar pesos em tabela de configuração versionada e validada por comitê técnico da SEPLAN. |

---

## 5. Validação Realizada e Evidências (Etapa 3B)

- **Bronze CNES:** `datasus_cnes_estabelecimentos_se.parquet` — **5.494 estabelecimentos ativos únicos** coletados em 275 páginas (`0` erros de paginação).
- **Reconciliação 6 → 7 dígitos:** **0 estabelecimentos órfãos** nos 5.494 registros; **75/75 municípios** atendidos (mínimo de 2 estabelecimentos SUS e 2 UBS por município).
- **Testes automatizados (`pytest -v`):** **11/11 testes aprovados** em `0,58s`, incluindo validação da fórmula do índice (`drift <= 0,02`) e reconciliação total Silver → Gold (população `2.210.004`, PIB 2023, `5.494` estabelecimentos ativos, `1.091` SUS e `789` UBS).

### Top 5 Municípios por Índice de Prioridade Social (Camada Gold)
| # | Faixa | Município | Território SEPLAN | Alfabetização (%) | PIB per Capita (R\$) | SUS / 10k hab. | Índice (0–100) |
| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: |
| 1 | Crítica | Poço Redondo | Alto Sertão Sergipano | 73,39% | 22.833,79 | 4,19 | **87,74** |
| 2 | Crítica | Brejo Grande | Baixo São Francisco | 75,75% | 15.677,34 | 5,10 | **86,66** |
| 3 | Crítica | Gararu | Alto Sertão Sergipano | 72,33% | 19.607,61 | 6,31 | **86,34** |
| 4 | Crítica | Riachão do Dantas | Centro-Sul Sergipano | 73,91% | 22.898,43 | 4,37 | **86,30** |
| 5 | Crítica | Tomar do Geru | Sul Sergipano | 74,03% | 17.385,36 | 6,66 | **84,16** |

### Ranking dos 8 Territórios de Planejamento (SEPLAN) por Prioridade Média Ponderada
| Território de Planejamento | Munic. | Estab. SUS | UBS | SUS / 10k hab. | Alfabetização | PIB per Capita (R\$) | Índice Médio Ponderado |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Médio Sertão Sergipano | 6 | 43 | 49 | 6,56 | 77,88% | 21.309,43 | **74,71** |
| Centro-Sul Sergipano | 5 | 124 | 88 | 5,27 | 80,12% | 21.522,33 | **73,82** |
| Alto Sertão Sergipano | 7 | 89 | 54 | 5,57 | 76,89% | 38.108,81 | **73,74** |
| Sul Sergipano | 11 | 157 | 120 | 6,24 | 80,55% | 21.904,52 | **70,59** |
| Agreste Central Sergipano | 14 | 142 | 147 | 5,63 | 80,92% | 26.204,83 | **68,91** |
| Baixo São Francisco | 14 | 109 | 94 | 8,95 | 80,49% | 20.059,25 | **64,84** |
| Leste Sergipano | 9 | 74 | 68 | 7,55 | 83,44% | 27.616,15 | **59,27** |
| Grande Aracaju | 9 | 353 | 169 | 3,44 | 92,95% | 30.215,46 | **52,04** |
