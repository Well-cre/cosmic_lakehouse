# Cosmic Lakehouse (`nasa_si`)

[![GitHub Repository](https://img.shields.io/badge/GitHub-Well--cre%2Fcosmic__lakehouse-181717?style=for-the-badge&logo=github)](https://github.com/Well-cre/cosmic_lakehouse)
[![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog%20%26%20DABs-FF3621?style=for-the-badge&logo=databricks)](https://docs.databricks.com/)
[![Python](https://img.shields.io/badge/Python-PySpark-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://spark.apache.org/docs/latest/api/python/)

## Descrição do Projeto
O **Cosmic Lakehouse** é um pipeline de engenharia de dados ponta a ponta construído na arquitetura **Medallion (`Bronze` → `Silver` → `Gold`)** no **Databricks** com **Unity Catalog** (`nasa_si`), voltado à ingestão incremental, padronização, validação de qualidade e análise de aproximações de asteroides e objetos próximos à Terra (NEOs) a partir das APIs públicas **JPL SBDB CAD** e **NASA NeoWs**.

Todo o fluxo é versionado no repositório **[Well-cre/cosmic_lakehouse](https://github.com/Well-cre/cosmic_lakehouse)** e orquestrado como código via **Databricks Asset Bundles (DABs)** em compute **Serverless**.

---

## Estrutura do Projeto e Catálogo Unity (`nasa_si`)

### 1. Estrutura do Repositório
```text
cosmic_lakehouse/
├── databricks.yml                  # Configuração principal do Databricks Asset Bundle e targets (dev)
├── resources/
│   └── cosmic_job.yml              # Definição declarativa do workflow pipeline_cosmic_lakehouse
├── ingestao_bronza_Cosmic.py       # Camada Bronze: extração API + Auto Loader incremental (CAD & NeoWs)
├── silver cosmic lakehouse.py      # Camada Silver: contrato comum, Data Quality e MERGE idempotente
├── gold cosmic lakehouse.py        # Camada Gold: tabelas analíticas, ranking PHA e reconciliação
└── README.md                       # Documentação oficial do projeto
```

### 2. Organização no Unity Catalog (`nasa_si`)
```text
nasa_si (Catalog)
├── landing (Schema / Volume)       # Arquivos JSON brutos extraídos das APIs CAD e NeoWs
├── bronze (Schema)
│   ├── Tables
│   │   ├── cad_raw                 # Dados brutos ingeridos da JPL SBDB CAD API
│   │   └── neows_raw               # Dados brutos ingeridos da NASA NeoWs API
│   └── Volumes
│       └── checkpoints             # Checkpoints do Structured Streaming / Auto Loader
├── silver (Schema)
│   └── Tables
│       └── aproximacoes_asteroides # Tabela unificada, deduplicada e validada (PK: fonte, id_evento)
└── gold (Schema)
    └── Tables
        ├── aproximacoes_por_mes_fonte         # Série mensal por fonte com distâncias e velocidades
        ├── objetos_maior_proximidade          # Top 200 aproximações mais próximas da Terra
        ├── objetos_perigosos_pha              # Recorte de objetos potencialmente perigosos (PHA)
        └── asteroides_famosos_ultima_proxima  # Histórico e próximas passagens (2000–2100) de 10 NEOs célebres
```[cite: 7]

---

## Orquestração do Job (`pipeline_cosmic_lakehouse`)

O workflow é executado em compute **Serverless** e gerenciado pelo Databricks Asset Bundle (`resources/cosmic_job.yml`) com o seguinte DAG de dependências[cite: 8, 9]:

```mermaid
flowchart LR
    bronze_neows["<b>bronze_neows</b><br/>ingestao_bronza_Cosmic<br/><i>Serverless</i>"]
    bronze_cad["<b>bronze_cad</b><br/>ingestao_bronza_Cosmic<br/><i>Serverless</i>"]
    silver_cad["<b>silver_cad</b><br/>silver cosmic lakehouse<br/><i>Serverless</i>"]
    silver_neows["<b>silver_neows</b><br/>silver cosmic lakehouse<br/><i>Serverless</i>"]
    gold["<b>gold</b><br/>gold cosmic lakehouse<br/><i>Serverless</i>"]

    bronze_cad --> silver_cad
    bronze_neows --> silver_neows
    silver_cad --> silver_neows
    silver_neows --> gold
```

| Task | Notebook | Parâmetros | Dependências | Função no Pipeline |
| :--- | :--- | :--- | :--- | :--- |
| **`bronze_cad`** | `ingestao_bronza_Cosmic.py` | `fonte: cad` | — | Ingestão incremental da fonte JPL CAD para `nasa_si.bronze.cad_raw` |
| **`bronze_neows`** | `ingestao_bronza_Cosmic.py` | `fonte: neows` | — | Ingestão incremental da fonte NASA NeoWs para `nasa_si.bronze.neows_raw` |
| **`silver_cad`** | `silver cosmic lakehouse.py` | `fonte: cad` | `bronze_cad` | Normalização, Data Quality e `MERGE` idempotente dos eventos CAD |
| **`silver_neows`** | `silver cosmic lakehouse.py` | `fonte: neows` | `bronze_neows`, `silver_cad` | Normalização, Data Quality e `MERGE` idempotente dos eventos NeoWs (sequencial para evitar conflito de escrita na mesma tabela Delta) |
| **`gold`** | `gold cosmic lakehouse.py` | — | `silver_neows` | Geração das 4 tabelas analíticas na `nasa_si.gold` e reconciliação com a Silver |[cite: 6, 7, 8]

---

## Funcionalidades do Projeto
- **Ingestão incremental com watermark (`_ingested_at`):** Tanto a Bronze quanto a Silver processam apenas novos lotes, evitando reprocessamento integral do histórico.
- **Idempotência garantida (`MERGE INTO`):** Executar o pipeline novamente sem novos dados na origem resulta em **0 linhas inseridas ou atualizadas** na Silver (`WHEN MATCHED AND s.atualizado_em > t.atualizado_em`).
- **3 Regras Explícitas de Data Quality na Silver:**
  1. Descarte de registros com `id_evento` ou `aproximacao_em` nulos.
  2. Descarte de registros com valores fisicamente inválidos (`distancia_min_km <= 0` ou `velocidade_rel_km_s <= 0`).
  3. Deduplicação determinística por `(fonte, id_evento)` via `row_number()` mantendo a revisão mais recente.
- **Reconciliação automática Silver → Gold:** Validação cruzada garantindo que o total de aproximações na Gold corresponde exatamente aos registros válidos na Silver.

---

## Testes de Software
- **Teste de depuração e resiliência:** Resolução de limites de requisição (`HTTP 403`/`429`), tratamento seguro de colunas opcionais (`_source_file` / `_ingested_at`) na Silver e tipagem explícita (`StructType`) com retry na consulta externa da Gold.
- **Teste de funcionamento e idempotência:** Execução completa via `databricks bundle run pipeline_cosmic_lakehouse --target dev` confirmando sucesso em todas as 5 tasks (`bronze_cad`, `bronze_neows`, `silver_cad`, `silver_neows`, `gold`), reconciliação `bate = true` e `0` linhas afetadas na segunda execução sem novidades.
- **Teste de segurança e governança:** Chaves de API protegidas via **Databricks Secrets** (nunca expostas no código ou no Git) e isolamento de dados no catálogo `nasa_si`.

---

## Tecnologias, Linguagens e Bibliotecas
- **Linguagens:** Python, SQL, YAML, PowerShell
- **Plataforma:** Databricks (Serverless Compute, Unity Catalog, Databricks Asset Bundles, Delta Lake, Auto Loader)
- **Bibliotecas:** `pyspark` (`functions`, `window`, `types`), `requests`
- **Versionamento:** Git & GitHub (`https://github.com/Well-cre/cosmic_lakehouse`)

---

## Passo a Passo: Como Clonar e Rodar o Projeto

### 1. Pré-requisitos
- Conta e workspace no **Databricks** com **Unity Catalog** habilitado.
- **Databricks CLI** instalado (`v0.200+`) e **Git** configurado na máquina.
- Chave gratuita da API da NASA cadastrada no **Databricks Secrets** (utilizada na extração NeoWs).

### 2. Clonar o repositório
```powershell
git clone [https://github.com/Well-cre/cosmic_lakehouse.git](https://github.com/Well-cre/cosmic_lakehouse.git)
cd cosmic_lakehouse
```

### 3. Configurar o Workspace do Databricks
1. Abra o arquivo `databricks.yml` e substitua o `host` pelo endereço do seu workspace Databricks:
   ```yaml
   targets:
     dev:
       mode: development
       default: true
       workspace:
         host: https://<seu-workspace>.cloud.databricks.com
   ```
2. Autentique o Databricks CLI no terminal:
   ```powershell
   databricks auth login --host https://<seu-workspace>.cloud.databricks.com
   ```

### 4. Validar e Fazer o Deploy do Asset Bundle
```powershell
databricks bundle validate
databricks bundle deploy --target dev
```

### 5. Executar o Pipeline Completo
```powershell
databricks bundle run pipeline_cosmic_lakehouse --target dev
```
> **Dica:** Por padrão, o job roda com `extrair = "nao"` (processando os arquivos já presentes na `landing` / `bronze`). Para forçar uma nova coleta nas APIs da NASA/JPL para um ano específico, passe os parâmetros do job na execução:
> ```powershell
> databricks bundle run pipeline_cosmic_lakehouse --target dev --params ano=2026,extrair=sim
> ```

### 6. Conferir os Resultados
- Acompanhe o grafo de execução das 5 tasks em **Jobs & Pipelines** → `[dev <seu_usuario>] pipeline_cosmic_lakehouse`.
- Consulte as tabelas finais no **Catalog Explorer** em `nasa_si.silver.aproximacoes_asteroides` e `nasa_si.gold.*`.

---

## Documentação de Referência
- [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)
- [Delta Lake MERGE & Change Data Feed](https://docs.databricks.com/aws/en/delta/)
- [NASA NeoWs API](https://api.nasa.gov/) | [JPL SBDB CAD API](https://ssd-api.jpl.nasa.gov/doc/cad.html)

---

## Gitflow e Contribuição
- **`main`:** Branch principal com a versão estável e validada do lakehouse.
- **`developer-v2` / `feature/*`:** Branches de desenvolvimento para novas fontes, regras de qualidade ou tabelas analíticas.
- **Commits semânticos:** Utilize prefixos padrão (`feat:`, `fix:`, `docs:`, `refactor:`).

Contribuições são bem-vindas! Basta abrir uma *issue* ou enviar um *Pull Request* em [Well-cre/cosmic_lakehouse](https://github.com/Well-cre/cosmic_lakehouse).

## Licença
Projeto desenvolvido para fins **educacionais e de portfólio** (Pós-graduação / MBA em Engenharia de Dados e IA), utilizando dados públicos da NASA e do JPL/Caltech.

## Contribuidores
- **Wellington Marani** — [@Well-cre](https://github.com/Well-cre)