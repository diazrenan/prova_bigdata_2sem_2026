# Fundamentos de Big Data — MercadoFacil

Este documento apresenta os fundamentos teóricos e arquiteturais de Big Data aplicados ao ecossistema de dados do **MercadoFacil**, conectando os conceitos da disciplina à implementação prática do pipeline desenvolvido.

---

## 1. Características de Big Data (5 Vs)

O cenário do MercadoFacil ilustra os cinco pilares fundamentais de Big Data desde a etapa de validação em amostra até a operação em larga escala:

* **Volume:** Refere-se à escala massiva de registros gerados continuamente pelas interações de e-commerce. Na amostra controlada de validação, trabalhamos com **60 eventos** de navegação/transação, **10 produtos** no catálogo, **15 avaliações** de clientes e um universo de **50 IDs de usuários** possíveis (faixa de `1000` a `1049`). Em escala, o volume atinge **5.000.000 de eventos** (`653.947.457 bytes`), exigindo particionamento e processamento distribuído em cluster.
* **Velocidade:** Diz respeito à taxa com que os dados são produzidos, ingeridos e processados. No MercadoFacil, eventos de interação ocorrem em fluxo contínuo (`view`, `add_to_cart` e `purchase`). No estágio `stream`, utilizamos **Spark Structured Streaming** com controle de *checkpoint* e gatilho `trigger(availableNow=True)`, que consome incrementalmente todos os arquivos disponíveis no momento da execução e encerra a consulta ao concluir — diferindo de um serviço de streaming continuamente ativo (24/7 com gatilhos de micro-lote periódicos, como `processingTime`), modelo que seria adotado em produção para ingestão em tempo real.
* **Variedade:** Representa a heterogeneidade de estruturas e formatos manipulados ao longo do ciclo de vida do dado. O pipeline integra quatro formatos distintos conforme a natureza de cada etapa:
  * **JSONL (JSON Lines):** Logs semiestruturados de eventos (`events.jsonl`) e textos não estruturados de avaliações (`reviews.jsonl`).
  * **JSON:** Documentos de catálogo orientados a esquema flexível (`products.json`) e saídas consolidadas da API e do orquestrador (`catalog_query.json`, `pipeline_summary.json`).
  * **Parquet:** Armazenamento colunar tipado e comprimido para consultas analíticas e treinamento de modelos (`events.parquet`, `products.parquet`, `features.parquet`).
  * **CSV:** Artefatos tabulares interoperáveis para agregações intermediárias, ranqueamentos de Data Warehouse e consumo em painéis (`wordcount.csv`, `event_counts.csv`, `revenue_by_user.csv`, `revenue_by_category.csv`, `sentiment.csv`, `top_categories.csv`, `dashboard_dataset.csv`).
* **Veracidade:** Trata da confiabilidade, consistência e rastreabilidade dos dados. No pipeline, a veracidade é assegurada por validação de esquema e tipagem estrita — como a normalização de tipos (`product_id` inteiro, `price` ponto flutuante) e o teste determinístico de *round-trip* (`parse(print(parse(x))) == parse(x)`) no estágio `nosql`, além do descarte de registros malformados ou nulos. Como limitação, a amostra atual é composta por **dados sintéticos** com distribuição controlada (`50` usuários e `10` produtos), que validam a lógica e a integridade referencial, mas não capturam ruídos reais de produção como eventos duplicados por falha de rede, *bots* ou sazonalidade extrema.
* **Valor:** É a conversão dos dados brutos em inteligência acionável para o negócio. No MercadoFacil, o pipeline transforma logs operacionais em métricas estratégicas: identificação dos produtos e categorias que concentram a receita (`sql`, `dw` e `viz` com `pct_share`), monitoramento do funil de conversão (`view` → `add_to_cart` → `purchase`), predição de propensão de compra via aprendizado de máquina (`ml`) e termômetro de satisfação dos clientes a partir das avaliações (`nlp`).

---

## 2. Estratégia de Escalabilidade

Para transicionar da amostra de **60 eventos** para o processamento de **milhões de registros**, a arquitetura abandona a execução local em memória única e adota princípios de computação distribuída:

* **Processamento distribuído com Apache Spark:** Os estágios intensivos (`stream`, `rdd` e `sql`) utilizam o motor distribuído do Spark. Em escala, o driver coordena múltiplos *executors* em nós trabalhadores, particionando RDDs e DataFrames horizontalmente. Operações *wide* (como `reduceByKey` no estágio `rdd` e `JOIN`/`GROUP BY` no estágio `sql`) realizam *shuffle* distribuído pela rede, permitindo escalar horizontalmente apenas adicionando mais nós ao cluster.
* **Uso do formato colunar Apache Parquet:** Diferente de JSONL e CSV (orientados a linha), o Parquet armazena dados por coluna com compressão nativa (Snappy/Zstd) e metadados de estatísticas por *row group*. Isso habilita técnicas como **projection pushdown** (ler apenas as colunas necessárias, como `price`, `price_ratio` e `user_bucket` no estágio `ml`) e **predicate pushdown** (filtrar blocos inteiros antes da descompressão, como `event_type = 'purchase'`), reduzindo drasticamente a leitura de disco e o tráfego de rede.
* **Separação entre armazenamento e processamento:** Os dados brutos e curados residem em armazenamento distribuído desacoplado (como HDFS ou Object Storage compatível com S3), enquanto os nós de computação do Spark são efêmeros e elásticos. Isso permite escalar o armazenamento de histórico independentemente da capacidade de CPU/RAM alocada para os *jobs* analíticos.
* **Possíveis gargalos e limitações:**
  * **Data Skew (desbalanceamento de partições):** Usuários muito ativos ou categorias campeãs de venda (como `eletronicos`) podem concentrar volume desproporcional de chaves durante *joins* e agregações, sobrecarregando um único *executor*.
  * **Coleta no Driver (`collect()`):** Na amostra, os resultados agregados são coletados no *driver* para gravar CSVs únicos em disco local. Em escala de milhões de registros de saída (por exemplo, milhões de usuários distintos no `rdd.py`), chamar `collect()` pode causar `OutOfMemoryError` no *driver*, exigindo escrita distribuída diretamente no sistema de arquivos de destino.
  * **Latência de inicialização e serialização:** O uso de UDFs ou transformações RDD em Python puro (`rdd.py`) incorre em custo de serialização entre a JVM do Spark e os processos *worker* do Python, tornando a API estruturada (`Spark SQL` / Catalyst Optimizer) mais eficiente para grandes volumes.

---

## 3. Ética, Privacidade e Legislação

O tratamento de eventos de navegação, compras e avaliações envolve dados comportamentais vinculados a indivíduos e exige observância rigorosa de princípios éticos e legais:

* **Proteção dos dados dos usuários:** Todos os artefatos intermediários e finais trafegam em ambientes isolados (containers com controle de diretório), evitando exposição acidental de logs brutos de clientes ou históricos individuais de consumo em endpoints públicos.
* **Minimização de dados pessoais:** O pipeline aplica o princípio da necessidade desde a modelagem. No dataset de eventos e na camada de Machine Learning (`features.parquet`), apenas atributos estritamente necessários para a análise (`user_id`, `product_id`, `price`, `price_ratio`, `user_bucket`) são processados, descartando nomes completos, CPFs, e-mails, endereços IP ou dados financeiros sensíveis.
* **Controle de acesso e segurança:** Os endpoints da API REST (`api.py`) expõem exclusivamente dados **agregados** (`/receita-por-categoria`, `/top-categorias`, `/resumo`), impedindo a consulta individualizada por `user_id` ou a extração do texto bruto das avaliações de clientes. Em ambiente produtivo, esse isolamento deve ser complementado por autenticação, autorização baseada em papéis (RBAC) e criptografia em trânsito (TLS) e em repouso.
* **Anonimização e pseudonimização:** Os identificadores utilizados no projeto (`user_id` de `1000` a `1049` e faixas `user_bucket`) são **sintéticos**, criados especificamente para a simulação e não vinculados a pessoas naturais reais. Embora o uso de chaves substitutas e agregação por *buckets* ilustre o desenho técnico de pseudonimização para ambientes analíticos, o uso de dados sintéticos não comprova por si só a pseudonimização efetiva de dados pessoais reais em produção, a qual exigiria gestão segura de chaves de mapeamento e avaliação contra reidentificação.
* **Relação com a LGPD (Lei nº 13.709/2018):** A arquitetura considera os princípios previstos no Art. 6º da LGPD como diretrizes de projeto — especificamente **finalidade** (uso delimitado para métricas de vendas e qualidade do catálogo), **adequação e necessidade** (coleta mínima sem atributos identificadores diretos), **segurança** (segregação entre camada analítica agregada e dados cadastrais) e **prevenção**. Ressalta-se que esses mecanismos representam boas práticas arquiteturais alinhadas à lei, e não uma comprovação de conformidade integral com a LGPD, a qual depende também de governança organizacional, bases legais documentadas, gestão de consentimento e controles operacionais em produção.

---

## 4. Cálculo de Armazenamento HDFS

### 4.1. Dados reais do arquivo em escala

Para o dimensionamento em escala, o arquivo **`events.jsonl`** foi gerado com **5.000.000 de eventos**, ocupando exatamente **`653.947.457 bytes`**.

Convertendo o tamanho real para Mebibytes ($\text{MiB}$, onde $1\text{ MiB} = 1.048.576\text{ bytes}$):

$$S = \frac{653.947.457}{1.048.576} \approx \mathbf{623,65\text{ MiB}}$$

### 4.2. Parâmetros HDFS considerados

* **Tamanho padrão de bloco HDFS ($B$):** `128 MiB` ($128 \times 1.048.576 = \mathbf{134.217.728\text{ bytes}}$).
* **Fator de replicação ($R$):** `3` (cada bloco lógico possui 3 réplicas físicas armazenadas em diferentes *DataNodes* do cluster).

### 4.3. Cálculo da quantidade e distribuição dos blocos

Como o HDFS divide arquivos grandes em blocos sequenciais e aloca um bloco lógico inteiro para qualquer fração residual, aplica-se o arredondamento para cima (*teto*):

$$N = \left\lceil \frac{653.947.457}{134.217.728} \right\rceil = \lceil 4,872288 \rceil = \mathbf{5\text{ blocos lógicos}}$$

A distribuição exata dos bytes entre os 5 blocos lógicos é:

* **4 blocos completos:** $4 \times 134.217.728\text{ bytes} = \mathbf{536.870.912\text{ bytes}}$ ($512,00\text{ MiB}$)
* **1 bloco parcial (residual):** $653.947.457 - 536.870.912 = \mathbf{117.076.545\text{ bytes}}$ ($\approx 111,65\text{ MiB}$)

### 4.4. Replicação (cópias físicas)

Com o fator de replicação $R = 3$, cada um dos 5 blocos lógicos é replicado 3 vezes no cluster:

$$N_{\text{físicos}} = 5 \times 3 = \mathbf{15\text{ cópias de blocos}}$$

### 4.5. Espaço total ocupado após a replicação

No HDFS, o último bloco parcial ocupa no sistema de arquivos subjacente dos *DataNodes* apenas o tamanho real dos dados gravados (`117.076.545 bytes`), e não o limite máximo de `128 MiB`. Portanto, o espaço físico total efetivamente ocupado no cluster é o tamanho real do arquivo multiplicado pelo fator de replicação:

$$E = 653.947.457\text{ bytes} \times 3 = \mathbf{1.961.842.371\text{ bytes}}$$

Convertendo para Gibibytes ($\text{GiB}$, onde $1\text{ GiB} = 1.073.741.824\text{ bytes}$):

$$E = \frac{1.961.842.371}{1.073.741.824} \approx \mathbf{1,83\text{ GiB}}$$

### 4.6. Importância arquitetural

* **Tolerância a falhas:** A replicação tripla distribuída entre nós e *racks* distintos garante que a falha simultânea de até dois *DataNodes* não cause perda de dados; o *NameNode* detecta a perda de réplicas via *heartbeats* e re-replica automaticamente os blocos sub-replicados.
* **Alta disponibilidade:** Como cada bloco está acessível em três nós diferentes, aplicações clientes e tarefas de leitura conseguem acessar uma cópia saudável imediatamente mesmo durante manutenções ou quedas de hardware.
* **Paralelismo e localidade de dados:** A divisão em 5 blocos de `128 MiB` define a unidade natural de paralelismo para motores distribuídos como o Apache Spark (gerando 5 partições iniciais de leitura), enquanto a replicação permite agendar tarefas diretamente nos nós onde os blocos residem (*data locality*), reduzindo gargalos de rede e maximizando a taxa de transferência sequencial de disco.