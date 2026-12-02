# ADR 005: Governança `LGPD by Design` — Segregação de PII, Pseudonimização `HMAC-SHA256` e *k-anonymity*

- **Status:** Aceito
- **Data:** 2026-12-02
- **Responsáveis:** Arquiteto de Soluções (Decisão) / Engenheiro de Dados Sênior (Implementação)
- **Sprint:** Sprint 4 — Etapa 4A (Diretriz 5.3.3 da EGD 2026–2027 / Decreto nº 1.313/2025 e Lei nº 13.709/2018)

---

## 1. Contexto

A **Diretriz 5.3.3 da Estratégia de Governo Digital de Sergipe (Decreto nº 1.313/2025)** exige protocolos explícitos de **anonimização e proteção de dados pessoais (LGPD — Lei nº 13.709/2018)** integrados à arquitetura de dados estadual.

Como as bases públicas das Sprints 1–3 (IBGE e CNES) contêm apenas dados agregados municipais ou de estabelecimentos (sem dados pessoais de cidadãos), criamos um módulo completo e auditável de **`LGPD by Design`** operando sobre uma base **100% sintética** de solicitações de serviços digitais de Sergipe, demonstrando na prática como proteger dados pessoais desde a ingestão até a publicação analítica.

---

## 2. Decisão Arquitetural

Implementamos uma arquitetura de privacidade em **3 zonas e 4 camadas de defesa**:

1. **Segregação na Bronze Restrita (`data/bronze/pii_restricted/`):**
   - `src/governance/generate_synthetic_servicos_se.py` gera `3.000` solicitações determinísticas (`seed=42`) de `1.800` cidadãos fictícios distribuídos nos **75 municípios reais de Sergipe**, marcadas com `_is_synthetic = TRUE` e domínio de e-mail `.invalid` (RFC 2606).
   - A pasta `data/` permanece estritamente bloqueada no `.gitignore`, impedindo que qualquer artefato com PII suba para controle de versão.
2. **Supressão + Pseudonimização `HMAC-SHA256` + Generalização na Silver (`src/governance/anonymize_servicos_lgpd.py`):**
   - **Supressão:** remove identificadores diretos (`nome_cidadao`, `cpf` aberto, `email`, `telefone`, `data_nascimento`, `bairro`).
   - **Pseudonimização criptográfica:** converte os 11 dígitos do CPF em `cidadao_token_hmac` via `HMAC-SHA256` usando chave secreta externa (`LGPD_HMAC_SECRET`, com fallback explícito e aviso de log apenas para desenvolvimento local). Permite contar cidadãos únicos sem expor o CPF nem sofrer ataque de força bruta.
   - **Generalização:** converte `data_nascimento` exata em 5 faixas etárias amplas (`0-17`, `18-29`, `30-44`, `45-59`, `60+`) e mantém a geografia apenas no nível municipal (`codigo_ibge`).
   - Grava atomicamente em `data/silver/fato_servicos_digitais_anonimizado_se.parquet`.
3. **Agregação Gold com *k-anonymity* (`k >= 5`):**
   - `data/gold/agg_servicos_digitais_territorio_se.parquet` remove totalmente `cidadao_token_hmac` e agrega por `territorio_planejamento × area_servico × faixa_etaria`.
   - Toda célula com menos de **5 cidadãos únicos** (`cidadaos_unicos_raw < 5`) tem todas as métricas numéricas mascaradas (`NULL`) e é sinalizada com `suprimido_lgpd = TRUE`, bloqueando reidentificação indireta por quase-identificadores.
4. **Testes automatizados anti-vazamento (`tests/test_lgpd_privacy.py`):**
   - Valida ausência de colunas PII proibidas, varredura por regex em todas as colunas textuais contra CPF e e-mail, propriedades criptográficas do HMAC, validade das faixas etárias e aplicação estrita do *k-anonymity* (`0` células divulgadas com `k < 5`).

---

## 3. Alternativas Consideradas

- **`SHA-256` simples sem chave secreta (*salt*):** descartado porque o espaço de CPFs brasileiros válidos possui apenas ~$10^9$ combinações — um atacante consegue gerar uma tabela pré-calculada (*rainbow table*) e reverter todos os CPFs em poucos minutos. O `HMAC-SHA256` com chave secreta externa elimina essa vulnerabilidade.
- **Criptografia reversível (`AES`) na camada Silver:** descartada pelo princípio da **minimização da LGPD** — a camada analítica não precisa recuperar o CPF original; manter dado reversível apenas amplia o impacto de um eventual vazamento.
- **Apenas remover Nome e CPF sem *k-anonymity*:** descartado porque quase-identificadores (`território pequeno + faixa etária rara + serviço específico`) permitem reidentificar cidadãos isolados (`k = 1..4`).

---

## 4. Trade-offs e Caminho de Evolução (Escala Governo de Sergipe)

| Dimensão | Limitação atual (Etapa 4A) | Evolução em escala estadual |
| :--- | :--- | :--- |
| **Gestão da chave HMAC** | Variável de ambiente local (`LGPD_HMAC_SECRET`) com fallback de dev. | Armazenar em **KMS / HashiCorp Vault / HSM estadual** com segregação de funções (equipe de dados não vê a chave) e política formal de rotação. |
| **Enquadramento jurídico (Art. 13 LGPD)** | Enquanto a chave secreta existir em cofre estadual, a Silver pseudonimizada continua sendo juridicamente dado pessoal (exige RBAC interno). | Restringir a Silver a perfis autenticados e expor publicamente (Diretriz 5.3.2) apenas a Gold agregada com *k-anonymity* (sem token). |
| **Privacidade vs. Utilidade** | Em territórios menos populosos, `k = 5` suprime uma fração elevada de células finas (observado na validação: 16 de 23 células suprimidas no Médio Sertão vs. 1 de 25 na Grande Aracaju). | Oferecer visões complementares menos fragmentadas (ex.: `Território × Área` sem cruzar faixa etária) ou aplicar **Privacidade Diferencial** quando houver múltiplos cruzamentos públicos. |
| **Reconstrução por diferença (*differencing attack*)** | Publicar o total estadual exato junto com uma única célula suprimida permitiria deduzir o valor oculto por subtração. | Em painéis públicos de alta criticidade, aplicar **supressão secundária** (ocultar também a 2ª menor célula do grupo) para impedir dedução aritmética. |

---

## 5. Validação Realizada e Evidências (Etapa 4A)

- **Transformação comprovada (amostra sintética `SE-2026-000001`):**
  - *Bronze Restrita:* `codigo_ibge=2800100 | nome='Bruno Silva Oliveira' | cpf='953.278.774-77' | data_nascimento='1993-04-21' | area='Saúde'`
  - *Silver LGPD:* `codigo_ibge=2800100 | token='0a81957b75f908d9...' (64 hex) | faixa_etaria='30-44' | area='Saúde'`
- **Testes automatizados (`pytest -v`):** **19/19 testes aprovados** (`1,08s`), sendo 11 do Lakehouse intersetorial + 8 específicos de privacidade LGPD (`0` colunas PII, `0` padrões de CPF/e-mail vazados, `0` células `< 5` divulgadas).
- **Evidência prática do *Privacy-Utility Trade-off* na Gold (`191` células totais, `66` suprimidas por `k < 5`):**

| Território de Planejamento | Células Totais (`Área × Faixa`) | Células Suprimidas (`k < 5`) | % Suprimido |
| :--- | ---: | ---: | ---: |
| Médio Sertão Sergipano | 23 | 16 | 69,6% |
| Leste Sergipano | 23 | 15 | 65,2% |
| Baixo São Francisco | 25 | 10 | 40,0% |
| Alto Sertão Sergipano | 24 | 9 | 37,5% |
| Sul Sergipano | 24 | 5 | 20,8% |
| Centro-Sul Sergipano | 23 | 5 | 21,7% |
| Agreste Central Sergipano | 24 | 5 | 20,8% |
| Grande Aracaju | 25 | 1 | 4,0% |
| **TOTAL** | **191** | **66** | **34,6%** |
