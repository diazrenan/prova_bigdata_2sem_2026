# Arquitetura e Operação em Nuvem (AWS) — MercadoFacil

Este documento detalha o procedimento completo de reprodução da infraestrutura e execução do pipeline na **Amazon Web Services (AWS)** (`us-east-1`), o dimensionamento de recursos e custos estimados, a análise de organização física dos dados no Amazon Athena e o desenho de segurança baseado em IAM de menor privilégio.

---

## 1. Reprodução Completa (Do Zero ao `terraform destroy`)

Os comandos abaixo reproduzem todo o ciclo de vida do ambiente na nuvem a partir da raiz do projeto (`mercadofacil/`):

### 1.1. Gerar o dataset determinístico em escala
```bash
python gerar_dados.py --modo escala --seed 42 --saida ./dados_escala
```
*(Para validação rápida com custo próximo a zero, pode-se utilizar `--modo amostra --saida ./dados_amostra` mantendo exatamente os mesmos comandos seguintes).*

### 1.2. Configurar as credenciais temporárias do AWS Academy Learner Lab
No painel do Learner Lab, clique em **AWS Details** $\rightarrow$ **Show** (ao lado de *AWS CLI*) e exporte as variáveis de sessão (incluindo `AWS_SESSION_TOKEN`):
```bash
export AWS_ACCESS_KEY_ID="ASIA..."
export AWS_SECRET_ACCESS_KEY="..."
export AWS_SESSION_TOKEN="..."
export AWS_DEFAULT_REGION="us-east-1"

# Validar identidade ativa
aws sts get-caller-identity
```

### 1.3. Inicializar o Terraform (`infra/`)
```bash
cd infra
terraform init
```

### 1.4. Planejar a infraestrutura
Certifique-se de que o arquivo `infra/terraform.tfvars` esteja preenchido com seu `lab_role_arn`, `bucket_name` único e `glue_script_s3_path` (ex.: `s3://<seu-bucket>/scripts/glue_job.py`):
```bash
terraform plan -out=tfplan
```

### 1.5. Provisionar os recursos na AWS (`terraform apply`)
Cria o bucket S3 (`awscc_s3_bucket`), o banco no Glue Data Catalog (`mercadofacil_db`), o Glue Job 4.0 (`mercadofacil-etl-job`) e o Glue Crawler (`mercadofacil-gold-crawler`):
```bash
terraform apply tfplan
cd ..
```

### 1.6. Fazer upload dos dados brutos para a camada `raw/` no S3
Substitua `<SEU_BUCKET>` pelo nome definido em `bucket_name`:
```bash
aws s3 cp ./dados_escala/events.jsonl s3://<SEU_BUCKET>/raw/events.jsonl
aws s3 cp ./dados_escala/products.json s3://<SEU_BUCKET>/raw/products.json
aws s3 cp ./dados_escala/reviews.jsonl s3://<SEU_BUCKET>/raw/reviews.jsonl
aws s3 cp ./dados_escala/titles.txt s3://<SEU_BUCKET>/raw/titles.txt
```

### 1.7. Fazer upload do script PySpark (`glue_job.py`) para o S3
```bash
aws s3 cp ./glue_job.py s3://<SEU_BUCKET>/scripts/glue_job.py
```

### 1.8. Executar o AWS Glue Job (`mercadofacil-etl-job`)
Inicia o processamento distribuído `RAW -> SILVER -> GOLD + QUARENTENA` e aguarda a conclusão:
```bash
RUN_ID=$(aws glue start-job-run --job-name mercadofacil-etl-job --query 'JobRunId' --output text)
echo "JobRunId: $RUN_ID"

# Acompanhar status até SUCCEEDED
aws glue get-job-run --job-name mercadofacil-etl-job --run-id "$RUN_ID" --query 'JobRun.JobRunState'
```

### 1.9. Executar o AWS Glue Crawler (`mercadofacil-gold-crawler`)
Cataloga automaticamente as tabelas Parquet gravadas em `s3://<SEU_BUCKET>/gold/` dentro do database `mercadofacil_db`:
```bash
aws glue start-crawler --name mercadofacil-gold-crawler

# Acompanhar status até READY
aws glue get-crawler --name mercadofacil-gold-crawler --query 'Crawler.State'
```

### 1.10. Consultar os resultados no Amazon Athena
Via console do Amazon Athena (selecionando o banco `mercadofacil_db` e configurando um local de saída de consultas em `s3://<SEU_BUCKET>/athena-results/`) ou via AWS CLI:
```bash
aws athena start-query-execution \
  --query-string "SELECT category, revenue FROM mercadofacil_db.receita_por_categoria ORDER BY revenue DESC;" \
  --query-execution-context Database=mercadofacil_db \
  --result-configuration OutputLocation=s3://<SEU_BUCKET>/athena-results/
```

### 1.11. Destruir toda a infraestrutura (`terraform destroy`)
O bloco `null_resource.empty_bucket_on_destroy` esvazia automaticamente objetos e versões do bucket antes de remover o S3 e os recursos do Glue:
```bash
cd infra
terraform destroy -auto-approve
```

---

## 2. Custo e Dimensionamento

### 2.1. Justificativa dos Workers do AWS Glue (`2x G.1X`)

O `aws_glue_job` foi dimensionado com **`worker_type = "G.1X"`** (`1 DPU` = `4 vCPUs` e `16 GB de RAM` por worker) e **`number_of_workers = 2`** (totalizando `2 DPUs`, sendo 1 nó *driver* e 1 *executor* com `32 GB de RAM` agregados):

* **Para o volume do projeto (`5.000.000` de eventos / `623,65 MiB` brutos):** Como `623,65 MiB` dividem-se em apenas `5` blocos/partições de `128 MiB`, 2 workers `G.1X` possuem memória suficiente para realizar o *broadcast join* entre `products` e `events`, aplicar deduplicação por janela (`Window`) e gravar as camadas `silver`, `gold` e `quarentena` em poucos minutos, sem desperdício de DPUs ociosas.
* **Para o cenário de escala de `1 TB` por base (`4 TB` brutos totais):** Mantendo a mesma configuração base (`2 workers G.1X` = `2 DPUs`) como linha de base para cálculo de custo unitário, o processamento sequencial em lotes exige maior tempo de execução; em produção contínua com SLA rígido, recomenda-se habilitar **Glue Auto Scaling** (`--enable-auto-scaling = true`) entre `2` e `10` workers `G.1X` para absorver picos sem pagar por capacidade ociosa.

### 2.2. Fonte e Data de Referência dos Preços

* **Fonte oficial:** Tabela pública de preços sob demanda (*AWS — Athena Pricing*) da **Amazon Athena** para a região **US East (N. Virginia — `us-east-1`)**, consultada para o ciclo de **2026**:
  * **Amazon S3 Standard:** `US$ 0,023` por GB-mês (faixa dos primeiros `50 TB/mês`).
  * **AWS Glue ETL Job (Apache Spark):** `US$ 0,44` por DPU-hora (cobrança por segundo, mínimo de 1 minuto).
  * **AWS Glue Crawler:** `US$ 0,44` por DPU-hora (mínimo padrão de `2 DPUs` por execução, mínimo de 10 minutos).
  * **Amazon Athena:** `US$ 5,00` por TB de dados escaneados (mínimo de `10 MB` por consulta; consultas DDL/metadados não são cobradas).

### 2.3. Premissas Adotadas para o Cenário de `1 TB` por Base (`4 TB` Brutos)

Para dimensionar o custo mensal recorrente considerando **1 TB (`1.024 GB`) para cada uma das 4 bases** (`events`, `products`, `reviews` e `features`):

1. **Volumetria e Compressão no S3 (Retenção de 1 mês em S3 Standard):**
   * **Camada `raw/` (JSONL/JSON/Parquet originais):** $4 \times 1.024\text{ GB} = \mathbf{4.096\text{ GB}}$ (`4,00 TB`).
   * **Camada `silver/` (Parquet + Snappy):** Taxa média de compressão colunar de ~`3,57x` sobre textos JSON/JSONL (`28%` do volume bruto) $\rightarrow 4.096\text{ GB} \times 0,28 = \mathbf{1.146,88\text{ GB}}$ (`1,12 TB`).
   * **Camada `gold/` (Tabelas agregadas de negócio):** Representa ~`5%` da camada Silver $\rightarrow 1.146,88\text{ GB} \times 0,05 = \mathbf{57,34\text{ GB}}$ (`0,056 TB`).
   * **Armazenamento Total no S3:** $4.096 + 1.146,88 + 57,34 = \mathbf{5.300,22\text{ GB/mês}}$.
2. **Frequência e Tempo de Processamento (Glue Job e Crawler):**
   * **Frequência de carga:** `1` execução batch consolidada por mês (ou carga incremental equivalente somando o mesmo volume mensal).
   * **Glue Job (`2 workers G.1X` = `2 DPUs`):** Taxa efetiva de leitura, validação, deduplicação e escrita Parquet de ~`27,3 GB/min` por cluster de `2 DPUs`, totalizando **`2,5 horas` (`150 minutos`)** por ciclo mensal para processar os `4 TB`.
   * **Glue Crawler (`2 DPUs`):** Varredura de esquema apenas na camada `gold/` (`57,34 GB`), levando **`10 minutos` (`0,1667 horas`)** por execução mensal.
3. **Consumo Analítico (Amazon Athena):**
   * **Frequência:** `30` consultas analíticas por mês (`1 consulta/dia` por analistas/dashboards).
   * **Volume escaneado por consulta:** Em média **`50 GB` (`0,0488 TB`)** por consulta sobre colunas selecionadas da camada `silver/` e `gold/` em Parquet, totalizando $\frac{30 \times 50}{1.024} = \mathbf{1,4648\text{ TB/mês}}$ escaneados.

### 2.4. Planilha Detalhada de Custos (Escala: `1 TB` por Base = `4 TB` Raw)

| Componente | Cálculo Detalhado (Fórmula × Preço Unitário) | Custo Mensal (US$) | Participação (%) |
| :--- | :--- | :---: | :---: |
| **Amazon S3 (`raw` + `silver` + `gold`)** | $(4.096 + 1.146,88 + 57,34)\text{ GB} \times \text{US\$ } 0,023/\text{GB}$ | **US$ 121,91** | **92,65%** |
| **Amazon Athena (Consultas SQL)** | $\left(\frac{30 \times 50\text{ GB}}{1.024}\right)\text{ TB} \times \text{US\$ } 5,00/\text{TB}$ | **US$ 7,32** | **5,56%** |
| **AWS Glue Job (`2x G.1X`)** | $2\text{ DPUs} \times 2,5\text{ h} \times \text{US\$ } 0,44/\text{DPU-h}$ | **US$ 2,20** | **1,67%** |
| **AWS Glue Crawler (`gold/`)** | $2\text{ DPUs} \times \left(\frac{10}{60}\right)\text{ h} \times \text{US\$ } 0,44/\text{DPU-h}$ | **US$ 0,15** | **0,11%** |
| **TOTAL ESTIMADO (Cenário 4 TB)** | Soma de armazenamento + processamento + consultas | **US$ 131,58 / mês** | **100,00%** |

*(Nota de comparação: na amostra/escala atual do projeto com `623,65 MiB` brutos, o custo de execução única completa na AWS fica abaixo de **US$ 0,60** no total).*

### 2.5. Componentes Dominantes e Otimizações Recomendadas

* **O que domina o custo:** O armazenamento contínuo no **Amazon S3 (`92,65%` do custo total)** domina amplamente a fatura, impulsionado principalmente pela retenção integral dos **`4 TB` de dados brutos (`raw/`)** em formato textual não comprimido (`JSONL`/`JSON`).
* **O que mudaríamos para reduzir custos em produção:**
  1. **Políticas de Ciclo de Vida (*S3 Lifecycle Policies*) na camada `raw/`:** Configurar transição automática dos arquivos brutos de `S3 Standard` (`US$ 0,023/GB`) para **`S3 Glacier Instant Retrieval` (`US$ 0,004/GB`)** após 7 dias ou **`S3 Glacier Deep Archive` (`US$ 0,00099/GB`)** após 30 dias — reduzindo o custo da camada `raw/` em mais de **82% a 95%**.
  2. **Compressão Gzip/Zstd na ingestão `raw/`:** Comprimir os arquivos `events.jsonl` antes do upload reduz o volume bruto em ~`70%`, cortando tanto o armazenamento S3 quanto o tráfego de rede.
  3. **Particionamento e projeção de partições no Athena:** Garantir que consultas analíticas filtrem sempre por colunas particionadas (como `category` ou `year/month`), evitando *full table scans* na camada `silver/`.

---

## 3. Organização Física dos Dados no Amazon Athena

Para avaliar o impacto do layout físico de armazenamento no S3 sobre o desempenho e o custo do Amazon Athena, projetamos duas organizações físicas distintas para a tabela analítica de vendas na camada `gold/`:

### 3.1. Comparativo de Layout Físico Projetado

* **Organização A — Tabela Plana (Sem Particionamento):**
  * Estrutura no S3: `s3://<bucket>/gold/receita_por_categoria/*.parquet` (arquivo Parquet único contendo todas as categorias agregadas).
  * Consulta executada no Athena:
    ```sql
    SELECT category, revenue
    FROM mercadofacil_db.receita_por_categoria
    ORDER BY revenue DESC;
    ```
* **Organização B — Tabela Particionada por Categoria (`PARTITIONED BY (category)`):**
  * Estrutura no S3: Diretórios estilo Hive (`s3://<bucket>/gold/vendas_particionadas/category=livros/*.parquet`, `category=eletronicos/*.parquet`, etc.), onde cada pasta armazena exclusivamente os registros daquela categoria.
  * Consulta equivalente filtrada no Athena:
    ```sql
    SELECT category, revenue
    FROM mercadofacil_db.vendas_particionadas
    WHERE category = 'livros';
    ```

### 3.2. Resultados Observados (Volume Escaneado e Tempo de Execução)

A tabela abaixo registra exclusivamente os indicadores obtidos na execução real da consulta sobre a tabela `receita_por_categoria` no Amazon Athena:

| Indicador | Resultado Real |
| :--- | :---: |
| **Tabela consultada** | `receita_por_categoria` |
| **Dados escaneados (*Data Scanned*)** | `0,15 KB` |
| **Linhas de entrada** | `5` |
| **Linhas de saída** | `5` |
| **Tempo de execução** | `431 ms` |
| **Runtime total** | `603 ms` |

> **Observação sobre a limitação experimental:** Foi realizada apenas uma consulta real no Amazon Athena sobre a tabela agregada `receita_por_categoria` (sem particionamento físico). Não foi executada uma segunda versão fisicamente particionada no ambiente AWS para medição comparativa lado a lado; portanto, não há dados experimentais coletados para calcular empiricamente o percentual de redução de leitura ou o fator de redução de custo entre os dois layouts neste ambiente.

### 3.3. Por que a Diferença Entre Layouts Ocorre (Fundamentação Técnica)

1. **Podagem de Partições (*Partition Pruning*):** Na **Organização B**, o Glue Data Catalog registra o mapeamento exato entre o valor da coluna `category` e o prefixo S3 correspondente (`.../category=livros/`). Quando o otimizador do Athena identifica o predicado `WHERE category = 'livros'`, ele descarta fisicamente os prefixos das demais categorias antes mesmo de abrir qualquer objeto no S3, reduzindo o volume escaneado em tabelas de grande porte.
2. **Leitura na Organização A:** Sem particionamento, mesmo utilizando formato colunar Parquet (que aplica *predicate pushdown* via estatísticas min/max de *row groups*), o Athena precisa listar e ler os metadados e páginas de coluna dos arquivos do diretório para filtrar as linhas correspondentes, o que tende a elevar a latência de I/O e o volume de bytes faturados à medida que a tabela cresce.

---

## 4. Segurança e IAM de Menor Privilégio (Ambiente de Produção)

No ambiente acadêmico do **AWS Academy Learner Lab**, a criação de papéis e políticas IAM é bloqueada por *Service Control Policies* (SCPs), exigindo o uso da `LabRole` pré-existente. Em um **ambiente produtivo real**, entretanto, jamais se deve utilizar uma *role* ampla compartilhada: cada *Glue Job* deve assumir uma **IAM Role dedicada** aplicando o **Princípio do Menor Privilégio** (*Least Privilege*), restringindo as ações exclusivamente aos prefixos S3 necessários e ao grupo de logs do CloudWatch do próprio *job*.

### 4.1. Matriz de Permissões Mínimas Necessárias

| Serviço | Escopo / Recurso | Ações IAM (`Action`) | Justificativa Técnica |
| :--- | :--- | :--- | :--- |
| **Amazon S3 (Leitura)** | `arn:aws:s3:::<bucket>/raw/*`<br>`arn:aws:s3:::<bucket>/scripts/*` | `s3:GetObject`<br>`s3:ListBucket` (com condição `s3:prefix` em `raw/` e `scripts/`) | Permite ao Glue ler exclusivamente os dados brutos da camada `raw/` e baixar o script `glue_job.py`, sem acesso de escrita na origem. |
| **Amazon S3 (Escrita)** | `arn:aws:s3:::<bucket>/silver/*`<br>`arn:aws:s3:::<bucket>/gold/*`<br>`arn:aws:s3:::<bucket>/quarentena/*`<br>`arn:aws:s3:::<bucket>/temp/*` | `s3:GetObject`<br>`s3:PutObject`<br>`s3:DeleteObject` | Necessário para gravar os arquivos Parquet das camadas `silver/`, `gold/` e `quarentena/` em modo `overwrite` (que cria novos arquivos e remove os anteriores do prefixo) e gerenciar arquivos temporários de *shuffle* do Spark. |
| **CloudWatch Logs** | `arn:aws:logs:us-east-1:<account>:log-group:/aws-glue/jobs/*` | `logs:CreateLogGroup`<br>`logs:CreateLogStream`<br>`logs:PutLogEvents`<br>`logs:AssociateKmsKey` | Permite que os *executors* e o *driver* do AWS Glue criem fluxos de log e gravem métricas/erros de execução para auditoria e *troubleshooting*. |
| **Glue Data Catalog** | `arn:aws:glue:us-east-1:<account>:catalog`<br>`arn:aws:glue:us-east-1:<account>:database/mercadofacil_db`<br>`arn:aws:glue:us-east-1:<account>:table/mercadofacil_db/*` | `glue:GetDatabase`<br>`glue:GetTable`<br>`glue:GetTables`<br>`glue:CreateTable`<br>`glue:UpdateTable` | Permite consultar metadados do banco `mercadofacil_db` e atualizar definições de tabelas catalogadas na camada `gold/`. |

### 4.2. Exemplo de Política IAM (JSON de Produção)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "S3ListBucketRestrictedPrefixes",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::mercadofacil-datalake-prod",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "raw/*",
            "silver/*",
            "gold/*",
            "quarentena/*",
            "scripts/*",
            "temp/*"
          ]
        }
      }
    },
    {
      "Sid": "S3ReadOnlyRawAndScripts",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": [
        "arn:aws:s3:::mercadofacil-datalake-prod/raw/*",
        "arn:aws:s3:::mercadofacil-datalake-prod/scripts/*"
      ]
    },
    {
      "Sid": "S3ReadWriteCuratedLayers",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": [
        "arn:aws:s3:::mercadofacil-datalake-prod/silver/*",
        "arn:aws:s3:::mercadofacil-datalake-prod/gold/*",
        "arn:aws:s3:::mercadofacil-datalake-prod/quarentena/*",
        "arn:aws:s3:::mercadofacil-datalake-prod/temp/*"
      ]
    },
    {
      "Sid": "GlueCloudWatchLogging",
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "arn:aws:logs:us-east-1:123456789012:log-group:/aws-glue/jobs/*"
    }
  ]
}
```