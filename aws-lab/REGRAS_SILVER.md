# Regras de Qualidade e Saneamento — Camada Silver (`glue_job.py`)

Este documento especifica todas as regras de validação, tipagem, deduplicação e quarentena aplicadas na transição **`RAW` $\rightarrow$ `SILVER`** pelo script PySpark `glue_job.py`[cite: 1].

---

## Resumo Geral das Regras

| # | Nome da Regra | Campo(s) Afetado(s) | Condição de Rejeição | Destino dos Rejeitados | Valor em `motivo_rejeicao` |
| :---: | :--- | :--- | :--- | :--- | :--- |
| **1** | **Schema explícito** | Todos (`EVENTS_SCHEMA` e `PRODUCTS_SCHEMA`) | Tipo de dado incompatível com o `StructType` na leitura JSON/JSONL | Descartado/anulado na leitura do Spark (`PERMISSIVE` padrão) | `—` *(Spark converte incompatibilidades para `null`)* |
| **2** | **Nulos obrigatórios** | `event_id`, `user_id`, `product_id`, `event_type`, `price`, `ts` | Qualquer campo obrigatório `NULL` ou `event_id` vazio (`trim(event_id) == ""`) | `s3://<bucket>/quarentena/events/` (Parquet) | `campo_obrigatorio_nulo` |
| **3** | **Domínio de `event_type`** | `event_type` | Valor fora do conjunto permitido `{"view", "add_to_cart", "purchase"}` | `s3://<bucket>/quarentena/events/` (Parquet) | `event_type_invalido` |
| **4** | **Preço inválido** | `price` | Preço menor ou igual a zero (`price <= 0.0`) | `s3://<bucket>/quarentena/events/` (Parquet) | `price_menor_ou_igual_a_zero` |
| **5** | **Duplicata de evento** | `event_id` | Mais de 1 ocorrência com o mesmo `event_id` (mantém apenas o registro de menor `ts`) | `s3://<bucket>/quarentena/events/` (Parquet) | `event_id_duplicado` |
| **6** | **Produto inválido** | `product_id`, `category`, `price` | `product_id` nulo, `category` nula/vazia, `price` nulo/$\le 0$ ou `product_id` duplicado | `s3://<bucket>/quarentena/products/` (Parquet) | `product_id_nulo`, `category_nula_ou_vazia`, `price_nulo_ou_menor_ou_igual_a_zero` ou `product_id_duplicado` |

---

## Detalhamento de Cada Regra

### 1. Schema explícito
* **Campo(s) afetado(s):**
  * **Eventos (`EVENTS_SCHEMA`):** `event_id` (`StringType`), `user_id` (`IntegerType`), `product_id` (`IntegerType`), `event_type` (`StringType`), `price` (`DoubleType`), `ts` (`LongType`).
  * **Produtos (`PRODUCTS_SCHEMA`):** `product_id` (`IntegerType`), `category` (`StringType`), `brand` (`StringType`), `price` (`DoubleType`), `title` (`StringType`).
* **Condição de rejeição:** Qualquer valor cujo tipo bruto no JSON/JSONL não possa ser convertido para o tipo declarado no `StructType` durante `spark.read.schema(...)`.
* **Destino dos rejeitados:** Não gera arquivo próprio nesta etapa — o Spark converte o campo incompatível para `null` (ou descarta linhas malformadas), fazendo com que o registro seja capturado imediatamente pela **Regra 2** ou **Regra 6**.
* **Motivo gravado em `motivo_rejeicao`:** `—` (não aplicável diretamente na leitura; caso um campo obrigatório vire `null`, recebe `campo_obrigatorio_nulo` em eventos ou o motivo correspondente em produtos)[cite: 1].

---

### 2. Nulos obrigatórios
* **Campo(s) afetado(s):** `event_id`, `user_id`, `product_id`, `event_type`, `price`, `ts`.
* **Condição de rejeição:** Qualquer um dos seis campos obrigatórios do evento estar nulo (`isNull()`) ou o identificador `event_id` conter apenas espaços em branco (`F.trim(F.col("event_id")) == ""`).
* **Destino dos rejeitados:** `s3://<bucket>/quarentena/events/` (formato Parquet, modo `overwrite`).
* **Motivo gravado em `motivo_rejeicao`:** `campo_obrigatorio_nulo`[cite: 1].

---

### 3. Domínio de `event_type`
* **Campo(s) afetado(s):** `event_type`.
* **Condição de rejeição:** O valor do tipo de evento não pertencer ao domínio válido `VALID_EVENT_TYPES = ("view", "add_to_cart", "purchase")` (`~F.col("event_type").isin(*VALID_EVENT_TYPES)`).
* **Destino dos rejeitados:** `s3://<bucket>/quarentena/events/` (formato Parquet, modo `overwrite`).
* **Motivo gravado em `motivo_rejeicao`:** `event_type_invalido`[cite: 1].

---

### 4. Preço inválido
* **Campo(s) afetado(s):** `price`.
* **Condição de rejeição:** O valor monetário do evento ser nulo (capturado pela Regra 2) ou menor ou igual a zero (`F.col("price") <= 0.0`).
* **Destino dos rejeitados:** `s3://<bucket>/quarentena/events/` (formato Parquet, modo `overwrite`).
* **Motivo gravado em `motivo_rejeicao`:** `price_menor_ou_igual_a_zero`[cite: 1].

---

### 5. Duplicata de evento
* **Campo(s) afetado(s):** `event_id` (ordenado por `ts` ascendente).
* **Condição de rejeição:** Existência de múltiplas ocorrências para o mesmo `event_id` entre os registros aprovados nas regras anteriores. Utiliza-se `Window.partitionBy("event_id").orderBy(F.col("ts").asc())` com `row_number()`: a primeira ocorrência (`_rn == 1`, mais antiga) segue para a camada Silver (`silver/events/`), enquanto todas as excedentes (`_rn > 1`) são rejeitadas.
* **Destino dos rejeitados:** `s3://<bucket>/quarentena/events/` (formato Parquet, modo `overwrite`, unida aos demais rejeitados de eventos via `unionByName`).
* **Motivo gravado em `motivo_rejeicao`:** `event_id_duplicado`[cite: 1].

---

### 6. Produto inválido
* **Campo(s) afetado(s):** `product_id`, `category`, `price`.
* **Condição de rejeição:** Avaliada em cascata antes de gravar `silver/products/` para garantir integridade referencial no `JOIN` da camada Gold:
  1. `product_id` nulo (`F.col("product_id").isNull()`) $\rightarrow$ `product_id_nulo`.
  2. `category` nula ou vazia (`F.col("category").isNull() | (F.trim(F.col("category")) == "")`) $\rightarrow$ `category_nula_ou_vazia`.
  3. `price` nulo ou menor/igual a zero (`F.col("price").isNull() | (F.col("price") <= 0.0)`) $\rightarrow$ `price_nulo_ou_menor_ou_igual_a_zero`.
  4. Duplicata de `product_id` (`_rn > 1` ordenado por `title` ascendente) $\rightarrow$ `product_id_duplicado`.
* **Destino dos rejeitados:** `s3://<bucket>/quarentena/products/` (formato Parquet, modo `overwrite`).
* **Motivo gravado em `motivo_rejeicao`:** `product_id_nulo`, `category_nula_ou_vazia`, `price_nulo_ou_menor_ou_igual_a_zero` ou `product_id_duplicado` (conforme a condição violada)[cite: 1].
