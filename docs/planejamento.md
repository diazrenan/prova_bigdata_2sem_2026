# Planejamento de Engenharia e Arquitetura de Big Data — MercadoFacil

---

## 1. Problema de Negócio

A **MercadoFacil**, plataforma de comércio eletrônico multi-categoria (`eletronicos`, `livros`, `casa`, `esporte` e `moda`), gera continuamente registros de navegação (`view`, `add_to_cart`), transações de compra (`purchase`), atualizações de catálogo e avaliações textuais de clientes. No cenário atual, esses dados encontram-se dispersos em arquivos heterogêneos (logs em JSONL, documentos de catálogo em JSON, listas textuais e tabelas colunares), dificultando a consolidação ágil de indicadores comerciais e operacionais.

A diretoria comercial e de operações enfrenta quatro gargalos principais:
1. **Visibilidade limitada de receita e participação (*share*):** Dificuldade para identificar rapidamente quais categorias e produtos concentram o faturamento realizado e qual é a representatividade percentual de cada segmento.
2. **Desconexão entre dados transacionais e percepção de qualidade:** Avaliações de clientes (`rating` e texto livre) não estão integradas às análises de vendas para apontar riscos de satisfação nas categorias líderes.
3. **Ausência de predição de conversão:** Falta de um modelo analítico capaz de estimar a propensão de compra com base no comportamento de preço (`price_ratio`) e perfil de usuário (`user_bucket`).
4. **Baixa reprodutibilidade e risco de gargalo de escala:** Processamentos manuais ou acoplados a máquinas locais não suportam o crescimento da base de eventos da amostra de validação (`60` registros) para a escala produtiva (`5.000.000` de eventos / ~`623,65 MiB` brutos).

---

## 2. Objetivos Mensuráveis

Para solucionar o problema de negócio, estabelecem-se os seguintes objetivos técnicos e analíticos verificáveis:

1. **Consolidação da Receita e Ranking Top 5:** Calcular com 100% de precisão determinística a receita realizada por categoria (`event_type = 'purchase'`), ranquear as **Top 5 categorias** e apurar o percentual de participação (`pct_share`) de cada uma no faturamento total.
2. **Processamento Distribuído Reprodutível:** Executar todos os estágios do pipeline (`wordcount`, `stream`, `nosql`, `rdd`, `sql`, `ml`, `nlp`, `dw`, `viz`, `pipeline` e `api`) de forma 100% determinística (mesma `seed` e `volume` gerando saídas idênticas) tanto na amostra local (`60` eventos) quanto em escala (`5.000.000` de eventos).
3. **Classificação de Sentimento e Predição de Conversão:**
   * Processar **100% das avaliações** (`reviews.jsonl`), classificando-as em sentimento positivo (`pos`), negativo (`neg`) ou neutro (`neu`).
   * Treinar e avaliar um modelo de Machine Learning sobre `features.parquet` para predição binária de conversão (`converteu`), registrando a métrica de acurácia (`accuracy`) no resumo consolidado (`pipeline_summary.json`).
4. **Disponibilização via API e Painel Analítico:** Servir os indicadores consolidados por meio de uma API REST (`FastAPI`) com tempo de resposta inferior a **200 ms** em consultas locais (`/health`, `/receita-por-categoria`, `/top-categorias`, `/resumo`) e gerar visualizações estáticas em alta resolução (`300 DPI`) para tomada de decisão executiva.
5. **Escalabilidade em Nuvem (Arquitetura Lakehouse):** Estruturar o fluxo de ingestão e armazenamento em camadas (`raw`, `silver` e `gold`) na AWS, permitindo consultas SQL serverless via Amazon Athena sem necessidade de provisionamento contínuo de servidores.

---

## 3. Dados e Fontes

Os dados do projeto são gerados de forma determinística pelo script fonte `gerar_dados.py` (com `seed` fixa e sequência temporal controlada a partir de `2024-01-01T00:00:00Z`), garantindo coerência de esquema entre o ambiente de desenvolvimento local (`--modo amostra`) e o ambiente de volume massivo (`--modo escala`):

| Coleção / Artefato | Formato(s) | Volume (Amostra) | Volume (Escala) | Campos Principais e Descrição |
| :--- | :--- | :--- | :--- | :--- |
| **Eventos (`events`)** | `events.jsonl`<br>`events.parquet` | 60 registros | 5.000.000 registros (~623,65 MiB) | `event_id`, `user_id` (`1000`–`1049`), `product_id`, `event_type` (`view`, `add_to_cart`, `purchase`), `price`, `ts` (epoch). |
| **Produtos (`products`)** | `products.json`<br>`products.parquet` | 10 registros | 250.000 registros | `product_id` (PK), `category` (5 categorias fixas), `brand` (5 marcas fixas), `price` (catálogo), `title`. |
| **Avaliações (`reviews`)** | `reviews.jsonl` | 15 registros | 1.250.000 registros | `review_id` (PK), `product_id` (FK), `rating` (`1` a `5`), `text` (comentário textual do cliente). |
| **Títulos (`titles`)** | `titles.txt` | 10 linhas | 250.000 linhas | Vocabulário textual derivado dos títulos dos produtos para contagem distribuída de palavras (`wordcount`). |
| **Features ML (`features`)** | `features.parquet` | 60 registros | 5.000.000 registros | `event_id`, `price`, `price_ratio` (`price / catalog_price`), `event_type_idx`, `user_bucket` (`0`–`9`), `converteu` (`0`/`1`). |

---

## 4. Ferramentas de Big Data e Justificativas

A seleção da pilha tecnológica equilibra portabilidade local, desempenho em processamento distribuído e aderência a padrões de mercado em nuvem:

* **Apache Spark 3.5.1 (PySpark — Core RDD, Spark SQL e Structured Streaming):**
  * *Justificativa:* Motor unificado de processamento distribuído em memória. Permite processar fluxos incrementais com controle de estado/checkpoint (`stream.py`), realizar transformações funcionais distribuídas (`wordcount.py` e `rdd.py`) e executar consultas relacionais otimizadas pelo *Catalyst Optimizer* (`sql.py`) com escalabilidade horizontal nativa.
* **Apache Parquet & PyArrow (`15.0.2`):**
  * *Justificativa:* Formato de armazenamento colunar comprimido (Snappy) que reduz drasticamente o espaço em disco e habilita *projection pushdown* e *predicate pushdown* tanto no Spark local quanto no Amazon Athena.
* **Docker (`python:3.10-slim-bookworm` + OpenJDK 17):**
  * *Justificativa:* Garante isolamento completo e reprodutibilidade determinística do ambiente de execução (fixando versões de Python, JVM e bibliotecas no `requirements.txt`), eliminando divergências entre máquinas de desenvolvimento e ambientes de avaliação.
* **Scikit-Learn (`1.4.2`) & Pandas (`2.2.2`):**
  * *Justificativa:* Ferramentas consolidadas para engenharia de atributos tabulares, treinamento de modelos supervisionados leves e reprodutíveis (`ml.py`) e preparação de datasets finais de visualização (`viz.py`).
* **FastAPI (`0.111.0`) & Uvicorn (`0.29.0`):**
  * *Justificativa:* Framework ASGI de alta performance para expor os resultados analíticos e o resumo do pipeline (`api.py`) por meio de endpoints REST padronizados e ordenados em JSON.
* **Amazon Web Services — S3, AWS Glue e Amazon Athena:**
  * *Justificativa:* Arquitetura Lakehouse serverless na nuvem. O **Amazon S3** desacopla armazenamento e computação organizando os dados nas camadas Medallion (`raw`, `silver`, `gold`); o **AWS Glue** automatiza o catálogo de metadados (*Data Catalog*) e transformações ETL; e o **Amazon Athena** permite executar consultas SQL diretamente sobre os arquivos Parquet no S3 com cobrança apenas por dados escaneados.

---

## 5. Arquitetura

![Arquitetura Híbrida de Big Data — MercadoFacil](img/arquitetura.png)

*(Arquivo editável disponível em `docs/img/arquitetura.excalidraw`)*

### Decisões do Desenho Arquitetural

1. **Separação explícita entre Execução Local e Nuvem AWS:**
   * **Ambiente Local (Container Docker):** Concentra o desenvolvimento determinístico, testes automatizados, orquestração completa via `run.sh` / `pipeline.py` e exposição imediata dos resultados via `viz.py` e `api.py` (porta `8000`). Essa abordagem permite iterar rapidamente sem custos de nuvem durante a validação lógica.
   * **Ambiente Cloud (AWS Lakehouse):** Projeta a operação em escala produtiva, onde os arquivos gerados na origem são ingeridos para o armazenamento distribuído e processados de forma elástica.
2. **Arquitetura Medallion no Amazon S3 (`raw` → `silver` → `gold`):**
   * **Camada `raw`:** Recebe os arquivos brutos (`events.jsonl`, `products.json`, `reviews.jsonl`, `titles.txt`) em seu formato original imutável, preservando auditoria e possibilidade de reprocessamento.
   * **Camada `silver`:** Armazena os dados limpos, validados contra esquema e convertidos para o formato colunar **Parquet** (`events.parquet`, `products.parquet`), otimizando leitura e compressão.
   * **Camada `gold`:** Consolida as tabelas do modelo dimensional (*Star Schema* com `fato_eventos`, `fato_avaliacoes` e dimensões) e agregações prontas para negócio (receita por categoria e ranking Top 5).
3. **Catálogo e Consulta Serverless (AWS Glue + Amazon Athena):**
   * *Crawlers* e *Jobs* do **AWS Glue** mantêm os esquemas atualizados no *Glue Data Catalog*, permitindo que o **Amazon Athena** consulte diretamente as camadas `silver` e `gold` em SQL padrão sem necessidade de manter clusters permanentes ativos.
4. **Desacoplamento dos Estágios no Pipeline Local:**
   * Cada estágio (`stream`, `wordcount`, `rdd`, `nosql`, `sql`, `ml`, `nlp`, `dw`, `viz`) opera sobre contratos claros de entrada e saída (CSV/Parquet/JSON), permitindo execução isolada via CLI (`./run.sh <estagio>`) ou encadeada pelo orquestrador (`pipeline.py`).

### Registro de Mudanças em Relação ao Planejamento Inicial

Ao longo da implementação e consolidação final do projeto, foram realizados os seguintes ajustes em relação ao desenho inicial:

1. **Gatilho de Streaming (`trigger(availableNow=True)` no lugar de streaming contínuo 24/7):**
   * *O que mudou:* No estágio `stream.py`, optou-se pelo modo de micro-lote disparado sob demanda (`availableNow=True`) com controle de *checkpoint*, em vez de um serviço continuamente bloqueante com `processingTime`.
   * *Por quê:* Garante que o pipeline batch/orquestrado (`pipeline.py`) e os testes automatizados processem todos os arquivos pendentes de forma incremental e encerrem o processo de forma determinística e previsível dentro do container.
2. **Desempate Determinístico no Ranking do Data Warehouse (`ROW_NUMBER()` no lugar de `RANK()`):**
   * *O que mudou:* Tanto na consulta analítica do modelo dimensional (`docs/modelo-dimensional.sql`) quanto na lógica de ranqueamento (`dw.py`), adotou-se a ordenação estrita por receita decrescente seguida de desempate alfabético por categoria (`ORDER BY receita_total DESC, category ASC`) com numeração sequencial única (`ROW_NUMBER()`).
   * *Por quê:* Evita que empates numéricos de receita retornem mais de 5 registros no corte `WHERE rank_receita <= 5`, assegurando cardinalidade exata para o dataset do dashboard e endpoints da API.
3. **Exposição de Dados Estritamente Agregados na API (`api.py`):**
   * *O que mudou:* A API REST foi restringida a servir exclusivamente métricas consolidadas (`revenue_by_category.csv`, `top_categories.csv`, `dashboard_dataset.csv` e `pipeline_summary.json`), carregadas em memória na inicialização.
   * *Por quê:* Atende ao princípio de minimização e privacidade de dados (LGPD), impedindo consultas individualizadas por `user_id` ou textos brutos de avaliações, além de garantir respostas instantâneas e determinísticas (chaves JSON ordenadas).

---

## 6. Riscos e Mitigações

| Risco Identificado | Categoria | Impacto | Probabilidade | Estratégia de Mitigação |
| :--- | :--- | :--- | :--- | :--- |
| **Estouro de memória no Driver (`OOM`) ao usar `collect()` em escala** | Escalabilidade | Alto | Média | Manter `collect()` restrito a resultados já agregados de baixa cardinalidade (ex.: categorias) e utilizar escrita distribuída nativa (`df.write.parquet`) para saídas volumosas em escala. |
| **Desbalanceamento de partições (*Data Skew*)** | Desempenho | Médio | Média | Utilizar particionamento adequado nas chaves de junção (`product_id`, `category`) e técnicas de *salting* ou *broadcast join* para tabelas de dimensão pequenas (`dim_produto`). |
| **Divergência de ambiente e versões (Python / Java / Spark)** | Operacional | Alto | Baixa | Fixar todas as dependências em `requirements.txt` e encapsular o runtime completo em imagem `Dockerfile` reproduzível (`python:3.10-slim` + `JDK 17`). |
| **Dados malformados ou inconsistência de tipos na ingestão** | Qualidade / Veracidade | Médio | Média | Aplicar validação estrita de esquema, normalização de tipos e testes determinísticos de *round-trip* (`nosql.py`), descartando registros inválidos antes da camada `silver`. |
| **Exposição indevida de dados comportamentais de usuários** | Segurança / LGPD | Alto | Baixa | Aplicar pseudonimização na origem (`user_id` sintético e `user_bucket`), restringir endpoints da API a agregações e configurar políticas IAM/S3 de menor privilégio na AWS. |

---

## 7. Cronograma de Execução

O desenvolvimento do projeto foi estruturado em seis etapas sequenciais:

| Etapa | Atividades Principais | Entregáveis | Status |
| :--- | :--- | :--- | :--- |
| **1. Planejamento e Fundamentos** | Definição do problema de negócio, requisitos arquiteturais, análise dos 5 Vs, cálculo de armazenamento HDFS e aspectos de LGPD. | `docs/planejamento.md`, `docs/fundamentos.md`, `docs/img/arquitetura.png` | Concluído |
| **2. Geração Determinística e Ingestão** | Implementação do gerador de dados (`amostra` e `escala`), ingestão incremental via Structured Streaming, WordCount e camada NoSQL. | `gerar_dados.py`, `stream.py`, `wordcount.py`, `nosql.py` | Concluído |
| **3. Processamento Distribuído e Analytics** | Transformações via RDD, consultas analíticas em Spark SQL, treinamento de ML e análise de sentimento NLP. | `rdd.py`, `sql.py`, `ml.py`, `nlp.py` | Concluído |
| **4. Modelagem Dimensional e DW** | Definição do *Star Schema* (fatos e dimensões), scripts DDL/SQL analíticos e geração do ranking Top 5. | `docs/modelo-dimensional.md`, `docs/modelo-dimensional.sql`, `dw.py` | Concluído |
| **5. Visualização, Orquestração e API** | Preparação do dataset analítico, geração dos gráficos PNG, orquestração ponta a ponta e construção da API REST. | `viz.py`, `docs/visualizacao.md`, `docs/img/*.png`, `pipeline.py`, `api.py` | Concluído |
| **6. Conteinerização e Validação Final** | Empacotamento em Docker (`Dockerfile` + `run.sh`), execução da suíte de testes automatizados (`pytest`) e revisão final. | `Dockerfile`, `run.sh`, `requirements.txt`, `README.md` | Concluído |