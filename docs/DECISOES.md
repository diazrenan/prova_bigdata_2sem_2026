# Decisões técnicas

## wordcount
- **Problema:** Extrair a frequência exata de termos nos títulos do catálogo (`titles.txt` / `products.json`), que possui 10 produtos (30 palavras totais) na amostra e 250.000 produtos (750.000 palavras) em escala, preservando a grafia original conforme exigido pelo enunciado.
- **Escolha:** Transformações funcionais distribuídas via PySpark RDD (`flatMap` com `split()`, mapeamento `(palavra, 1)` sem alteração de caixa e `reduceByKey`).
- **Alternativas consideradas:** Dicionário Python em memória (`collections.Counter`) no driver e funções de array em Spark SQL (`explode(split(...))`).
- **Por que a escolha:** O `reduceByKey` executa pré-agregação local (*map-side combine*) antes do *shuffle*, consolidando termos de baixa cardinalidade (como `premium`, `umbrella`, `tenis` e `livro`, que ocorrem 3 a 4 vezes já nos 10 itens da amostra) com tráfego mínimo de rede mesmo nos 250.000 produtos em escala, enquanto a preservação estrita de *case* atende à regra determinística da especificação.
- **Limitações e riscos:** Como não aplica normalização de maiúsculas/minúsculas nem remove *stopwords*, variações de caixa ou plural são contabilizadas como chaves distintas caso apareçam em fontes externas não padronizadas.
- **O que mudaria em outro cenário:** Se a entrada viesse de cadastros manuais sem padrão de caixa e o objetivo fosse busca textual livre, aplicaria normalização de caixa e um pipeline `Tokenizer` + `StopWordsRemover` do Spark MLlib.

## stream
- **Problema:** Contabilizar a distribuição de eventos do funil (`view`, `add_to_cart`, `purchase`) sobre o fluxo de chegada (`events.jsonl`), onde 60% são `view` (40 na amostra), 30% `add_to_cart` (14 na amostra) e 10% `purchase` (6 na amostra; 5.000.000 de eventos em escala).
- **Escolha:** Apache Spark Structured Streaming lendo o fluxo JSON com schema explícito, executando agregação direta `groupBy("event_type").count()` sem janelamento temporal e gravando em modo `complete`.
- **Alternativas consideradas:** Agregação com janelas temporais deslizantes (`window(col("ts"), ...)`) e processamento batch agendado via cron.
- **Por que a escolha:** O objetivo do estágio é consolidar o saldo acumulado por tipo de evento em todo o fluxo processado; evitar janelas temporais elimina a complexidade de configuração de *watermark* e descarte de eventos atrasados, reutilizando a mesma engine Catalyst do restante do pipeline.
- **Limitações e riscos:** O modo `complete` sem janela mantém o estado acumulado indefinidamente em memória e reescreve toda a tabela de saída a cada micro-lote, além de não detectar picos horários isolados.
- **O que mudaria em outro cenário:** Para monitoramento operacional em tempo real com detecção de anomalias por minuto/hora e retenção limitada de estado, adicionaria `withWatermark` + `groupBy(window(col("ts"), "5 minutes"), col("event_type")).count()` com ingestão via **Amazon Kinesis** ou **Apache Kafka**.

## NoSQL
- **Problema:** Persistir e consultar registros semiestruturados de produtos (`10` na amostra; `250.000` em escala) e avaliações (`15` na amostra; `1.250.000` em escala) com leitura pontual por identificador (`product_id`, `review_id`).
- **Escolha:** Modelo orientado a documentos / chave-valor (estrutura JSON/JSONL indexada por chave primária `product_id` e `review_id`).
- **Alternativas consideradas:** Banco relacional normalizado (PostgreSQL) com tabelas separadas para atributos por categoria e colunas `JSONB`.
- **Por que a escolha:** Catálogos de e-commerce possuem atributos heterogêneos entre as 5 categorias (`eletronicos`, `livros`, `casa`, `esporte`, `moda`) e alta proporção de leituras por chave única (1,25 milhão de reviews em escala), onde o acesso direto por chave evita *joins* e tabelas esparsas.
- **Limitações e riscos:** Agregações analíticas transversais (como soma de receita por categoria cruzando eventos e produtos) exigem *full scan* e têm alto custo de leitura.
- **O que mudaria em outro cenário:** Se houvesse necessidade de transações ACID multi-tabela para controle rigoroso de estoque e pagamento, adotaria **PostgreSQL** ou **Amazon Aurora** para o núcleo transacional.

## RDD
- **Problema:** Calcular a receita total realizada por cliente (`user_id`) a partir dos eventos brutos (`events.jsonl`), onde na amostra 6 usuários distintos geraram R$ 1.816,26 (ticket entre R$ 124,75 e R$ 520,12).
- **Escolha:** PySpark Core RDD API aplicando `filter(event_type == 'purchase')`, mapeamento para pares `(user_id, price)` e agregação distribuída com `reduceByKey`.
- **Alternativas consideradas:** Pandas (`groupby('user_id')['price'].sum()`) em memória única e Spark SQL (`GROUP BY user_id`).
- **Por que a escolha:** Enquanto o Pandas carregaria todo o `events.jsonl` em escala (`653.947.457 bytes` $\approx$ `623,65 MiB`) na RAM de um único processo, o RDD particiona o arquivo em 5 blocos de `128 MiB` e soma parcialmente por usuário antes do *shuffle*.
- **Limitações e riscos:** Não se beneficia da geração de código *whole-stage* (Tungsten) nem da otimização lógica do Catalyst, consumindo mais CPU e memória JVM que DataFrames.
- **O que mudaria em outro cenário:** Em pipelines de produção sem requisito explícito de uso de RDD, implementaria a mesma agregação via **Spark DataFrame API** para aproveitar a vetorização Parquet e o otimizador Catalyst.

## SQL
- **Problema:** Cruzar os eventos de compra (`events.jsonl`) com o catálogo (`products.json`) para obter a receita agregada por categoria (`category`), consolidando R$ 885,52 em `livros` (48,76%), R$ 679,58 em `eletronicos` (37,42%) e R$ 251,16 em `moda` (13,83%) na amostra.
- **Escolha:** Apache Spark SQL executando `INNER JOIN` por `product_id`, filtro `event_type = 'purchase'` e `GROUP BY category`.
- **Alternativas consideradas:** Junção manual via `cogroup` em RDD e banco analítico embutido local (SQLite).
- **Por que a escolha:** A tabela de produtos (`10` linhas na amostra; `250.000` em escala) tem cardinalidade 20x menor que a tabela de eventos (`60` vs. `5.000.000`), permitindo que o otimizador Catalyst utilize **Broadcast Hash Join** e evite movimentar os `623,65 MiB` de eventos pela rede.
- **Limitações e riscos:** Se o catálogo crescer para dezenas de milhões de SKUs ultrapassando `spark.sql.autoBroadcastJoinThreshold` (10 MB), o plano degrada para *SortMergeJoin* com *shuffle* pesado.
- **O que mudaria em outro cenário:** Se houvesse forte concentração de vendas em poucos `product_id` (*data skew*), ativaria o **Adaptive Query Execution (AQE)** para dividir partições enviesadas dinamicamente.

## ML
- **Problema:** Prever a conversão de eventos (`converteu = 1` para `purchase`, `0` para `view`/`add_to_cart`) em uma base com desbalanceamento de 90% negativos (54 na amostra) contra 10% positivos (6 na amostra), usando `price`, `price_ratio` e `user_bucket`.
- **Escolha:** `DecisionTreeClassifier` (`test_size=0.3`, split 70/30 com 42 linhas de treino e 18 de teste) avaliado contra a baseline **ZeroR** (predição constante da classe majoritária `0`, que atinge 90,00% na base completa e 94,44% no subconjunto de teste), com exclusão obrigatória de `event_type_idx`.
- **Alternativas consideradas:** Regressão Logística e treino ingênuo mantendo `event_type_idx` nas *features*.
- **Por que a escolha:** `event_type_idx` é derivado diretamente de `event_type` (`2` $\iff$ `purchase`), o que causaria **data leakage** (100% de acurácia artificial e inutilidade em produção). A árvore de decisão sem leakage é interpretável e não exige padronização de escala entre `price` (`[10, 500]`) e `user_bucket` (`[0, 9]`).
- **Limitações e riscos:** Na amostra de 60 linhas com split 70/30 (18 linhas de teste), a árvore atingiu **88,89%** de acurácia (`16/18` acertos, abaixo dos `94,44%` do ZeroR no teste) devido à baixa quantidade de positivos no treino e à independência sintética entre preço e conversão no gerador; em escala (5M linhas), o modelo converge para a acurácia do ZeroR (~90%).
- **O que mudaria em outro cenário:** Em dados reais com correlação comportamental, usaria **Gradient Boosted Trees (LightGBM/XGBoost)** com ajuste de peso de classe (`scale_pos_weight = 9`) e avaliação por **PR-AUC** e **F1-Score** em vez de acurácia.

## NLP
- **Problema:** Classificar automaticamente o sentimento (`pos`, `neu`, `neg`) das avaliações textuais de `reviews.jsonl` (15 registros na amostra; 1.250.000 em escala) e confrontar com o `rating` (1 a 5).
- **Escolha:** Classificador léxico baseado em dicionário de polaridade em português, pontuando tokens positivos (`excelente`, `adorei`, `otima`, `satisfeito`) e negativos (`pessimo`, `ruim`, `defeito`, `horrivel`, `decepcionado`).
- **Alternativas consideradas:** Vetorização TF-IDF + Naive Bayes e modelos Transformers pré-treinados (BERTimbau).
- **Por que a escolha:** O vocabulário das avaliações possui termos explícitos alinhados ao rating (`pos` $\rightarrow$ 4–5, `neu` $\rightarrow$ 3, `neg` $\rightarrow$ 1–2), garantindo 100% de concordância na amostra (10 `neg`, 3 `neu`, 2 `pos`) sem exigir GPU ou bibliotecas pesadas no container.
- **Limitações e riscos:** Ignora palavras fora do vocabulário (*OOV*), não inverte polaridade diante de negações (*"não recomendo"*) e não detecta ironia.
- **O que mudaria em outro cenário:** Em produção com textos livres reais de consumidores brasileiros, substituiria o léxico estático por **VADER/LeIA** (regras de negação e intensificadores) ou *fine-tuning* do **BERTimbau (`neuralmind/bert-base-portuguese-cased`)**.

## DW
- **Problema:** Modelar os eventos transacionais e cadastrais para consultas analíticas de BI por produto, cliente e tempo, suportando até 5.000.000 de fatos e 250.000 produtos em escala.
- **Escolha:** **Esquema Estrela (*Star Schema*)** com a tabela central **`fato_eventos`** ligada às dimensões **`dim_produto`**, **`dim_usuario`** e **`dim_tempo`** (`docs/modelo-dimensional.sql`).
- **Alternativas consideradas:** Modelo normalizado em 3ª Forma Normal (*Snowflake*) e tabela única desnormalizada (*One Big Table*).
- **Por que a escolha:** Isola atributos descritivos repetidos (como `category` de cardinalidade 5 e `brand` de cardinalidade 5) em `dim_produto`, reduzindo redundância na fato de 5 milhões de linhas e exigindo no máximo um `JOIN` direto para qualquer consulta analítica.
- **Limitações e riscos:** Exige manutenção de chaves substitutas e regras de *Slowly Changing Dimension* (SCD Tipo 2) se preços ou categorias de produtos mudarem historicamente.
- **O que mudaria em outro cenário:** Para dashboards de altíssima concorrência no Athena/Redshift com latência sub-segundo, materializaria uma camada agregada em **One Big Table** alimentada a partir do *Star Schema*.

## visualização
- **Problema:** Apresentar visualmente a receita e a participação percentual por categoria (`top_categories.csv` / `dashboard_dataset.csv`) de forma clara e reprodutível na documentação (`docs/visualizacao.md`).
- **Escolha:** Geração programática de gráficos estáticos em `300 DPI` com **Matplotlib / Seaborn** (`viz.py`), usando barras horizontais ordenadas, rótulos diretos de valor/percentual e destaque cromático na categoria líder (`livros` — R$ 885,52 / 48,76%).
- **Alternativas consideradas:** Gráficos manuais em planilhas e dashboards web interativos (Metabase/Superset).
- **Por que a escolha:** Integrado ao script `run.sh`, elimina trabalho manual, garante alinhamento tipográfico exato e versiona as imagens (`docs/img/grafico_receita_categoria.png`) diretamente no repositório Git.
- **Limitações e riscos:** Arquivos PNG estáticos não permitem filtros dinâmicos por período ou marca pelo leitor.
- **O que mudaria em outro cenário:** Para acompanhamento diário por gestores de categoria, conectaria o **Amazon QuickSight** diretamente ao catálogo do Athena na camada `gold/`.

## pipeline integrado
- **Problema:** Orquestrar de ponta a ponta todas as etapas (geração determinística com `seed=42`, processamento RDD/SQL/Streaming/ML/NLP, carga DW, gráficos e validação) de forma reprodutível no container Docker e na nuvem.
- **Escolha:** Execução encadeada via shell script (`run.sh`) em ambiente containerizado (`Dockerfile` com Python 3.10 e Spark 3.5.1), complementada pelo script híbrido `glue_job.py` (arquitetura Medallion `Raw` $\rightarrow$ `Silver` $\rightarrow$ `Gold` + `Quarentena`).
- **Alternativas consideradas:** Execução manual de cada script Python isoladamente e orquestração com Apache Airflow local.
- **Por que a escolha:** Garante que qualquer avaliador reproduza exatamente os mesmos artefatos (R$ 1.816,26 de receita na amostra; 653,95 MB em escala) com um único comando sem overhead de subir banco de metadados e scheduler do Airflow no container.
- **Limitações e riscos:** Não possui retentativa automática granular por etapa em caso de falha transitória de rede ou I/O.
- **O que mudaria em outro cenário:** Em produção multi-jobs na AWS, orquestraria as etapas com **AWS Step Functions** disparadas por eventos do S3 (EventBridge).

## api
- **Problema:** Disponibilizar os indicadores analíticos consolidados pelo pipeline (`receita_by_category.csv`, `top_categories.csv` e resumo executivo) via HTTP JSON para clientes externos sem expor acesso direto ao sistema de arquivos ou S3.
- **Escolha:** **FastAPI** executado via `./run.sh api --input <diretório> [--port 8000]`, expondo os endpoints `GET /health`, `GET /receita-por-categoria`, `GET /receita-por-categoria/{categoria}`, `GET /top-categorias` e `GET /resumo`, utilizando `SortedJSONResponse` para respostas determinísticas e tratamento de erros (`404`/`405`) com payload `{"erro": "..."}`.
- **Alternativas consideradas:** Flask e leitura direta dos arquivos CSV/Parquet pelos clientes.
- **Por que a escolha:** O FastAPI com `SortedJSONResponse` garante ordenação determinística das chaves JSON, baixa sobrecarga de memória no container Docker e documentação OpenAPI (`/docs`) gerada automaticamente.
- **Limitações e riscos:** Lê os arquivos consolidados do diretório informado em `--input` a cada requisição e não implementa cache em memória nem autenticação por token no escopo atual.
- **O que mudaria em outro cenário:** Sob alta concorrência de chamadas, adicionaria cache em **Redis**, autenticação via **Amazon API Gateway + JWT** e consulta direta ao Athena/Redshift.

---

## Nuvem (AWS)

### Alternativa ao recurso bloqueado para criar o bucket
- **Problema:** Provisionar via Terraform (`us-east-1`) um bucket S3 privado e destruível para o Data Lake dentro do AWS Academy Learner Lab, onde o recurso padrão `aws_s3_bucket` falha por restrições de *Service Control Policy* (SCP).
- **Escolha:** Utilizar o recurso **`awscc_s3_bucket`** do provider `hashicorp/awscc` (`~> 0.70`), declarando `public_access_block_configuration` com todas as 4 flags `true` e limpeza pré-destroy via `null_resource` (`boto3` `object_versions.delete()`).
- **Alternativas consideradas:** Usar `aws_s3_bucket` padrão do provider `hashicorp/aws` (`5.31.0`) e criar o bucket manualmente pelo console AWS fora do Terraform.
- **Por que a escolha:** O `aws_s3_bucket` do provider `aws` 5.x executa chamadas extras de leitura (`GetBucketAccelerateConfiguration`, `GetBucketReplication`) bloqueadas pela SCP da `LabRole`, enquanto o `awscc_s3_bucket` opera via Cloud Control API com permissões aceitas no Lab e mantém 100% da infra como código.
- **Limitações e riscos:** O `awscc_s3_bucket` não possui o atributo nativo `force_destroy = true`, exigindo o `null_resource` auxiliar com `boto3` para remover objetos e versões antes do `terraform destroy`.
- **O que mudaria em outro cenário:** Em uma conta AWS corporativa sem SCP restritiva, utilizaria o recurso nativo **`aws_s3_bucket`** com `force_destroy = true` e `aws_s3_bucket_public_access_block` separados.

### Definição e propósito de cada camada (`raw`, `silver`, `gold`)
- **Problema:** Organizar os dados do pipeline no S3 desde a ingestão bruta (`events.jsonl`, `products.json`, `reviews.jsonl`) até as tabelas prontas para consulta analítica no Athena.
- **Escolha:** Arquitetura **Medallion** em três camadas no mesmo bucket S3: `raw/` (dados brutos imutáveis no formato de origem), `silver/` (dados validados, deduplicados e tipados em Parquet) e `gold/` (tabelas agregadas de negócio em Parquet catalogadas pelo Glue Crawler).
- **Alternativas consideradas:** Armazenar todos os arquivos em uma única pasta plana no S3 ou carregar os JSONs brutos diretamente no Athena sem camada intermediária.
- **Por que a escolha:** Consultar `653,95 MiB` de JSONL bruto diretamente no Athena exigiria parsing textual a cada query; a conversão para Parquet na `silver/` reduz o volume em ~72% (compressão colunar Snappy) e isola erros de schema antes da agregação na `gold/`.
- **Limitações e riscos:** Mantém cópias dos dados em três estágios, aumentando o consumo de armazenamento S3 (92,65% do custo total projetado de US$ 131,58/mês em escala de 4 TB).
- **O que mudaria em outro cenário:** Aplicaria *S3 Lifecycle Policies* na camada `raw/` para mover arquivos brutos com mais de 30 dias para **S3 Glacier Deep Archive** (`US$ 0,00099/GB-mês`), reduzindo em mais de 95% o custo de retenção histórica.

### Regras de validação da silver e tratamento dos rejeitados
- **Problema:** Garantir que registros corrompidos nos eventos (`60` na amostra; `5.000.000` em escala) ou produtos (`10` na amostra; `250.000` em escala) não distorçam o cálculo de receita nem quebrem o job ETL.
- **Escolha:** Aplicação de schema explícito (`StructType`), validação de nulos em campos obrigatórios, domínio de `event_type` (`view`, `add_to_cart`, `purchase`), `price > 0` e deduplicação por `event_id` e `product_id` via `Window.partitionBy`, gravando os inválidos em **`quarentena/events`** e **`quarentena/products`** (Parquet) com a coluna **`motivo_rejeicao`**.
- **Alternativas consideradas:** Descartar linhas inválidas silenciosamente com `.dropna()` / `.filter()` ou abortar o job inteiro ao encontrar o primeiro registro malformado.
- **Por que a escolha:** O descarte silencioso impediria auditar falhas na origem, e abortar o job paralisaria toda a entrega analítica; a quarentena tipada preserva 100% dos registros rejeitados com rastreabilidade do motivo exato.
- **Limitações e riscos:** Registros enviados para `quarentena/` não são reprocessados automaticamente sem intervenção ou fluxo de correção na fonte.
- **O que mudaria em outro cenário:** Em pipelines críticos de faturamento, adicionaria métricas de qualidade (Great Expectations / AWS Glue Data Quality) disparando alertas via SNS caso a taxa de rejeição ultrapassasse 1% do lote.

### Escolha das tabelas gold
- **Problema:** Definir quais agregações analíticas materializar na camada `gold/` em Parquet para responder às perguntas de negócio no Amazon Athena e alimentar o Crawler (`mercadofacil_db`).
- **Escolha:** Duas tabelas analíticas em Parquet: **`receita_por_categoria`** (espelhando a regra do `sql.py`: `JOIN` events + products, filtro `purchase`, `SUM(price)` por `category`) e **`funil_conversao_categoria`** (contagem de `view`, `add_to_cart`, `purchase`, receita total, ticket médio e `taxa_conversao_pct` por categoria).
- **Alternativas consideradas:** Materializar apenas uma tabela simples de receita total ou exportar toda a tabela fato granular na camada `gold/`.
- **Por que a escolha:** `receita_por_categoria` garante paridade direta com o resultado local (`livros` R$ 885,52, `eletronicos` R$ 679,58, `moda` R$ 251,16), enquanto `funil_conversao_categoria` entrega em uma única leitura de poucos kilobytes os KPIs completos de conversão sem exigir *joins* repetitivos no Athena.
- **Limitações e riscos:** Tabelas pré-agregadas por categoria não permitem filtrar por intervalo de horário específico ou por `user_id` individual (que permanecem na `silver/`).
- **O que mudaria em outro cenário:** Se os analistas precisassem de cortes diários ou por marca (`brand`), adicionaria uma terceira tabela Gold `fato_vendas_diarias_marca` particionada por data.

### Tipo e número de workers do job
- **Problema:** Dimensionar a capacidade computacional do `aws_glue_job` (`glue_version = "4.0"`) para processar desde a amostra até o dataset em escala (`623,65 MiB` brutos) dentro dos créditos e limites do Learner Lab.
- **Escolha:** **`worker_type = "G.1X"`** (`1 DPU` = 4 vCPUs e 16 GB RAM por worker) com **`number_of_workers = 2`** (total de `2 DPUs` / 32 GB RAM), ao custo unitário de `US$ 0,44/DPU-hora`.
- **Alternativas consideradas:** Workers `G.2X` (`2 DPUs` cada) ou clusters maiores com `10` workers `G.1X`.
- **Por que a escolha:** Os `623,65 MiB` em escala dividem-se em apenas 5 partições de `128 MiB`; 2 workers `G.1X` comportam integralmente o *broadcast* de `products` e o processamento das 5 partições em poucos minutos (~US$ 0,15 a US$ 0,30 por execução), enquanto 10 workers gerariam ociosidade e 5x mais custo sem ganho proporcional.
- **Limitações e riscos:** Para volumes na casa de múltiplos terabytes (ex.: 4 TB brutos), 2 workers `G.1X` levam cerca de 2,5 horas por execução em lote.
- **O que mudaria em outro cenário:** Em produção com volume variável entre dias normais e picos de Black Friday, habilitaria o **AWS Glue Auto Scaling** (`--enable-auto-scaling = true`) com mínimo de `2` e máximo de `10` workers `G.1X`.

### Organização física dos dados comparada no Athena
- **Problema:** Avaliar o impacto do layout físico dos arquivos Parquet no S3 sobre o volume de dados escaneados e o tempo de consulta no Amazon Athena.
- **Escolha:** Tabela plana sem particionamento (`gold/receita_por_categoria/*.parquet`) medida diretamente no Athena (`0,15 KB` escaneados, `5` linhas de entrada/saída, `431 ms` de execução e `603 ms` de runtime total), comparada conceitualmente com o layout particionado por categoria (`PARTITIONED BY (category)` em pastas `category=<valor>/`).
- **Alternativas consideradas:** Particionamento por chave de alta cardinalidade como `event_id` ou `user_id` (que geraria milhares de arquivos minúsculos — *small files problem*).
- **Por que a escolha:** Como `category` possui apenas 5 valores distintos e é o principal filtro das consultas de negócio, o particionamento estilo Hive permite ao Athena aplicar **Partition Pruning** (lendo apenas 1/5 das pastas), embora na medição real realizada tenha sido executada apenas a tabela plana agregada (`0,15 KB`), não havendo dados experimentais comparativos coletados para a versão particionada neste ambiente.
- **Limitações e riscos:** Na tabela agregada atual de apenas 5 linhas (`0,15 KB`), particionar por `category` criaria 5 arquivos minúsculos e aumentaria o overhead de listagem S3 (`LIST`) sem benefício prático.
- **O que mudaria em outro cenário:** Na tabela granular de eventos em escala (`5.000.000` de linhas ou `1 TB` por base), particionaria fisicamente a camada `silver/` e `gold/` por `category` (ou `year/month/day`) e compactaria os arquivos Parquet para blocos próximos de `128 MB`.