# BCB Lakehouse on Databricks (End-to-End)

Pipeline de Engenharia de Dados ponta a ponta que coleta dados oficiais do **Banco Central do Brasil (BCB)** diariamente, processa em **Arquitetura Medalhão (Landing → Bronze → Silver → Gold)** com **PySpark** e **Delta Lake** no **Databricks Serverless**, orquestra a execução completa via **GitHub Actions + Databricks Jobs** e disponibiliza indicadores macroeconômicos em um **AI/BI Dashboard**.

---

## Arquitetura da Solução

```mermaid
%%{init: {'flowchart': {'rankSpacing': 65}}}%%
flowchart LR
    subgraph Fonte["APIs Oficiais BCB (Olinda OData)"]
        A1["PTAX Moedas"]
        A2["PTAX Cotações Diárias"]
        A3["Boletim Focus Anual"]
    end

    subgraph Orquestracao["GitHub Actions (Seg-Sex 19h BRT)"]
        B1["1. extract_bcb.py"]
        B2["2. trigger_job.py"]
        B1 --> B2
    end

    subgraph Databricks["Databricks Lakehouse (Serverless + Unity Catalog)"]
        L["Landing Volume<br/>/Volumes/workspace/landing/raw_api"]
        BR["Bronze (Delta)<br/>01_bronze_ingestion"]
        SI["Silver (Delta)<br/>02_silver_transformations"]
        GO["Gold (Star Schema + Mart)<br/>03_gold_modeling"]
        BI["AI/BI Dashboard<br/>Panorama Macroeconômico"]
        L --> BR --> SI --> GO --> BI
    end

    A1 & A2 & A3 --> B1
    Orquestracao -->|"1. Upload JSONL particionado<br/>2. Dispara Job via SDK"| Databricks
```

---

## Stack Tecnológica

| Camada | Tecnologias |
| :--- | :--- |
| **Ingestão & Automação** | Python 3.11, `requests`, `databricks-sdk`, GitHub Actions (`cron` + `workflow_dispatch`) |
| **Armazenamento & Governança** | Databricks Unity Catalog, Volumes (Landing), Delta Lake |
| **Processamento & Modelagem** | PySpark (Window Functions, Pivot, Schema Enforcement), Databricks Serverless |
| **Orquestração** | Databricks Lakeflow Jobs (tarefas encadeadas com dependências) |
| **Visualização** | Databricks AI/BI Dashboards (SQL Analytics) |
| **Versionamento** | Git, GitHub e Databricks Git Folders |

---

## Fontes de Dados

Os dados são extraídos diretamente do servidor oficial **Olinda (OData)** do Banco Central do Brasil:

* **PTAX — Cadastro de Moedas:** lista oficial de moedas monitoradas pelo BCB.
* **PTAX — Cotações por Período:** boletins diários de compra, venda e paridade para `USD`, `EUR`, `GBP`, `JPY`, `CAD` e `CHF`.
* **Boletim Focus — Expectativas de Mercado Anuais:** projeções de mediana, média, mínimo, máximo e desvio padrão para **Selic**, **IPCA** e **PIB Total** (`baseCalculo = 0`).

---

## Camadas da Arquitetura Medalhão

### 1. Landing (`/Volumes/workspace/landing/raw_api`)
Armazena arquivos JSON Lines (`.json`) brutos particionados no estilo Hive por data de coleta no fuso horário de Brasília (`ingestion_date=YYYY-MM-DD`).

### 2. Bronze (`workspace.bronze`)
Ingestão fiel dos arquivos brutos em tabelas Delta com metadados de auditoria (`_ingested_at`, `_source_file` e `ingestion_date` inferida automaticamente da partição):
* `workspace.bronze.ptax_moedas`
* `workspace.bronze.ptax_cotacoes`
* `workspace.bronze.focus_expectativas`

### 3. Silver (`workspace.silver`)
Padronização de nomes em inglês (`snake_case`), tipagem explícita (`DATE`, `TIMESTAMP`, `DOUBLE`, `INT`), validação de nulos/valores positivos, cálculo de `spread` (`sell_rate - buy_rate`) e **deduplicação com Window Functions** mantendo o registro mais recente por chave natural:
* `workspace.silver.ptax_moedas`
* `workspace.silver.ptax_cotacoes`
* `workspace.silver.focus_expectativas`

### 4. Gold (`workspace.gold`)
Modelagem dimensional (**Star Schema**) e Data Mart analítico pronto para consumo em BI:

| Tabela | Tipo | Descrição e Principais Métricas |
| :--- | :--- | :--- |
| `dim_moedas` | Dimensão | Cadastro de moedas com flag `is_monitored` |
| `dim_calendario` | Dimensão | Calendário contínuo (`year`, `quarter`, `month`, `year_month`, `is_weekend`) |
| `fact_cambio_diario` | Fato | 1 cotação oficial de fechamento por moeda/dia, variação diária (`%`), médias móveis de 7 e 30 dias úteis e volatilidade (30d) |
| `fact_focus_expectativas` | Fato | Histórico Focus com variação frente à pesquisa anterior (`median_change`) e flag da coleta mais recente (`is_latest_survey`) |
| `mart_panorama_macro` | Data Mart | Visão integrada cruzando cotação diária do Dólar (`USD`) com projeções Focus (Selic, IPCA e PIB) do ano corrente |

---

## Orquestração e Resultados

### Pipeline Automatizado (`bcb_lakehouse_medallion_pipeline`)
De segunda a sexta às 19h (horário de Brasília), o GitHub Actions executa `extract_bcb.py` (com janela padrão de 7 dias para cobrir feriados/finais de semana e suporte a backfill manual via parâmetro `days_back`) e aciona o Job do Databricks via `trigger_job.py`, aguardando a conclusão das 3 camadas encadeadas.

![Execução do Job Medallion no Databricks](docs/images/pipeline_job.png)

### Dashboard Analítico (Databricks AI/BI)
Painel publicado consumindo diretamente `workspace.gold` com KPIs atuais (Dólar, Selic, IPCA e PIB), filtro dinâmico de moeda, comparativo entre cotação de fechamento e média móvel de 30 dias e evolução das expectativas Focus.

![Dashboard Panorama Macroeconômico BCB](docs/images/dashboard_bcb.png)

---

## Estrutura do Repositório

```text
bcb-lakehouse-databricks/
├── .github/
│   └── workflows/
│       └── daily_ingestion.yml       # Agendamento diário e disparo manual (backfill)
├── docs/
│   └── images/
│       ├── dashboard_bcb.png         # Print do dashboard publicado
│       └── pipeline_job.png          # Print do Job encadeado no Databricks
├── ingestion/
│   ├── extract_bcb.py                # Extração das APIs do BCB e upload para o Volume
│   └── trigger_job.py                # Disparo e monitoramento do Job via Databricks SDK
├── notebooks/
│   ├── bronze/
│   │   └── 01_bronze_ingestion       # Landing -> Bronze (Delta + metadados)
│   ├── silver/
│   │   └── 02_silver_transformations # Limpeza, tipagem e deduplicação
│   └── gold/
│       └── 03_gold_modeling          # Dimensões, Fatos e Data Mart macroeconômico
├── requirements.txt                  # Dependências Python da ingestão
└── README.md
```

---

## Destaques Técnicos e Decisões de Engenharia

* **Resiliência na coleta:** retentativas automáticas (*retry*) com espera entre chamadas e codificação explícita de parâmetros OData (`%20` preservando `$` e aspas simples) exigida pelo servidor Olinda.
* **Controle de fuso horário:** partições geradas explicitamente em **UTC-3 (Brasília)** para evitar requisições com a data do dia seguinte em execuções noturnas nos runners UTC do GitHub Actions.
* **Idempotência nas camadas analíticas:** reprocessamentos e múltiplas cargas no mesmo dia não geram duplicidade na Silver nem na Gold graças à deduplicação por chave natural e priorização do boletim de fechamento.

---

## Como Reproduzir

1. Faça o fork ou clone do repositório:
   ```bash
   git clone [https://github.com/fredsmuk/bcb-lakehouse-databricks.git](https://github.com/fredsmuk/bcb-lakehouse-databricks.git)
   ```
2. No Databricks, crie o Volume `/Volumes/workspace/landing/raw_api` e os schemas `bronze`, `silver` e `gold` dentro do catálogo `workspace`.
3. Conecte o repositório via **Git Folders** no Databricks e crie o Job `bcb_lakehouse_medallion_pipeline` encadeando os 3 notebooks (`01_bronze_ingestion` → `02_silver_transformations` → `03_gold_modeling`).
4. Configure os **Repository Secrets** no GitHub (`Settings → Secrets and variables → Actions`):
   * `DATABRICKS_HOST`: URL do workspace Databricks
   * `DATABRICKS_TOKEN`: Personal Access Token gerado no Databricks
   * `DATABRICKS_JOB_ID`: ID numérico do Job criado
5. Execute o workflow **Coleta Diaria Banco Central** manualmente na aba **Actions** informando `365` em `days_back` para a carga histórica inicial.