# Análise Crítica dos Resultados e Modelos — MercadoFacil

---

## 1. Resultados Obtidos na Amostra e em Escala

### 1.1. Resultados Reais Consolidados na Amostra (`volume = 60`)

Na execução determinística sobre a amostra controlada (`60` eventos, `10` produtos no catálogo e `15` avaliações), o pipeline produziu os seguintes indicadores consolidados:

* **Funil de Eventos (`events.jsonl` / `stream.py`):**
  * **Visualizações (`view`):** `40` eventos (`66,67%`)
  * **Adições ao carrinho (`add_to_cart`):** `14` eventos (`23,33%`)
  * **Compras efetivadas (`purchase`):** `6` eventos (`10,00%`)
  * **Receita Total Realizada:** **R$ 1.816,26** (ticket médio de **R$ 302,71** por compra)
* **Receita, Ranking Top 5 e Participação por Categoria (`sql.py`, `dw.py` e `viz.py`):**
  Apenas 3 das 5 categorias do catálogo registraram transações de compra na amostra:

| Rank | Categoria (`category`) | Receita Realizada (R$) | Participação (`pct_share`) | Compras (`purchase`) |
| :---: | :--- | :---: | :---: | :---: |
| **1** | `livros` | R$ 885,52 | 48,76% | 2 |
| **2** | `eletronicos` | R$ 679,58 | 37,42% | 2 |
| **3** | `moda` | R$ 251,16 | 13,83% | 2 |

* **Receita por Usuário (`rdd.py`):**
  Os `6` pedidos foram realizados por `6` usuários distintos: `user_id 1038` (**R$ 520,12**), `1029` (**R$ 401,43**), `1000` (**R$ 365,40**), `1049` (**R$ 278,15**), `1014` (**R$ 126,41**) e `1024` (**R$ 124,75**).
* **Contagem de Palavras nos Títulos (`wordcount.py`):**
  Dos `10` produtos (`30` palavras totais), os termos mais frequentes foram `premium` (`4`), `umbrella` (`4`), `tenis` (`3`), `livro` (`3`), `camiseta` (`3`) e `ultra` (`3`).
* **Distribuição de Sentimentos (`nlp.py`):**
  Das `15` avaliações processadas, `10` foram classificadas como **negativas (`neg` — 66,67%)**, `3` como **neutras (`neu` — 20,00%)** e `2` como **positivas (`pos` — 13,33%)**.

### 1.2. Extrapolação Proporcional para o Cenário em Escala (`volume = 5.000.000`)

Como o gerador determinístico (`gerar_dados.py`) utiliza os mesmos pesos de probabilidade (`EVENT_TYPE_WEIGHTS = (6, 3, 1)`), mesma distribuição uniforme de preços (`[10.0, 500.0]`) e fator de escala exato de $\frac{5.000.000}{60} = 83.333,33\times$ entre amostra e escala, a projeção de volume e faturamento para a execução completa na AWS é:

| Métrica / Artefato | Amostra Real (`60` eventos) | Escala Projetada (`5.000.000` eventos) |
| :--- | :---: | :---: |
| **Tamanho bruto de `events.jsonl`** | ~`7,85 KiB` | `653.947.457 bytes` (`623,65 MiB` / `1,83 GiB` no HDFS com $R=3$) |
| **Total de Produtos (`products`)** | `10` | `250.000` |
| **Total de Avaliações (`reviews`)** | `15` | `1.250.000` |
| **Volume de `view` (60%)** | `40` (`66,67%`) | ~`3.000.000` |
| **Volume de `add_to_cart` (30%)** | `14` (`23,33%`) | ~`1.500.000` |
| **Volume de compras (`purchase` — 10%)** | `6` (`10,00%`) | ~`500.000` |
| **Receita Total Realizada** | **R$ 1.816,26** | ~**R$ 151.355.000,00** (com as 5 categorias ativas) |

> **Observação estrutural:** Diferente da amostra (onde o sorteio de `10` produtos omitiu `casa` e `esporte`), em escala (`250.000` produtos) todas as **5 categorias fixas** (`eletronicos`, `livros`, `casa`, `esporte`, `moda`) são populadas uniformemente, equilibrando a participação percentual (`pct_share`) em torno de ~20% por categoria.

---

## 2. Avaliação Crítica do Modelo de Machine Learning

### 2.1. Escolha e Justificativa da Linha de Base (*Baseline* ZeroR)

Para avaliar se o modelo supervisionado (`DecisionTreeClassifier`) realmente extrai padrões úteis dos dados, adotou-se como linha de base o classificador **ZeroR (*Zero Rule*)**, que ignora todas as *features* de entrada e prediz invariavelmente a **classe majoritária** observada no conjunto de treino.

* **Justificativa:** O problema de predição de conversão (`converteu ∈ {0, 1}`) possui **desbalanceamento estrutural de classes**. Como a distribuição do funil segue os pesos `(6, 3, 1)` para `(view, add_to_cart, purchase)`, aproximadamente **90% dos eventos são de não-conversão (`converteu = 0`)** e apenas **10% são compras (`converteu = 1`)**. Nesse cenário, um classificador trivial que sempre responde `0` atinge **90,00% de acurácia global** na amostra (`54` não-conversões em `60` eventos). Portanto, qualquer modelo de ML com acurácia igual ou inferior a `90%` não agrega poder preditivo real acima do acaso majoritário.

### 2.2. Comparação entre `DecisionTreeClassifier` e ZeroR

Treinando o `DecisionTreeClassifier` sobre as *features* legítimas (`price`, `price_ratio` e `user_bucket`) na amostra (`60` registros):

* **Acurácia ZeroR (base completa):** **90,00%** (`54 / 60` acertos predizendo sempre `0`).
* **Acurácia `DecisionTreeClassifier` (split 80/20, `random_state=42`):** **91,67%** (contra **83,33%** do ZeroR no mesmo subconjunto de teste), e **94,44%** no split 70/30 (contra **88,89%** do ZeroR).
* **Análise crítica:** Embora a árvore de decisão supere numericamente a *baseline* na amostra pequena, esse ganho marginal reflete principalmente **sobreajuste (*overfitting*)** às combinações específicas de `price` e `user_bucket` dos `6` eventos de compra da amostra. Como na geração determinística (`gerar_dados.py`) o sorteio de `event_type` é estatisticamente independente do preço e do usuário, em escala (`5.000.000` de registros) a árvore de decisão tende a convergir para a mesma taxa do ZeroR (**~90,00%**), demonstrando que a acurácia isolada é uma métrica enganosa para classes desbalanceadas — sendo recomendável complementar a avaliação com **Precision, Recall, F1-Score e PR-AUC** para a classe minoritária (`converteu = 1`).

---

## 3. Relação entre Sentimento Calculado e Rating

No gerador determinístico (`gerar_dados.py`), cada avaliação é criada a partir de um vocabulário fechado (`REVIEW_VOCAB`) em que o texto já possui um rótulo de sentimento acoplado à faixa numérica da nota (`rating`):

* **Positivo (`pos`) → `rating` 4 ou 5:** Na amostra (`2` avaliações: `rev-000000000002` e `rev-000000000014`), ambas possuem `rating = 4` e frases como *"otima qualidade entrega rapida satisfeito"* e *"produto excelente adorei recomendo muito"*.
* **Neutro (`neu`) → `rating` 3:** Na amostra (`3` avaliações: `rev-000000000001`, `rev-000000000006` e `rev-000000000010`), todas possuem `rating = 3` e frases como *"razoavel cumpre o basico sem surpresas"* ou *"mediano poderia ser melhor mas serve"*.
* **Negativo (`neg`) → `rating` 1 ou 2:** Na amostra (`10` avaliações, sendo cinco com `rating = 1` e cinco com `rating = 2`), todas contêm termos claramente pejorativos como *"decepcionado produto fraco perda de dinheiro"*, *"pessimo quebrou rapido nao recomendo"* ou *"ruim veio defeito atendimento horrivel"*.

### Avaliação da Captura pelo Léxico e Pontos de Falha

* **Onde o léxico captura bem:** Como o vocabulário da base é controlado e livre de ambiguidades sintáticas, palavras-chave unigramas de alta polaridade (`excelente`, `adorei`, `otima`, `satisfeito`, `pessimo`, `ruim`, `defeito`, `horrivel`, `decepcionado`, `razoavel`, `mediano`) permitem que o analisador léxico (`nlp.py`) alcance **100% de concordância** entre o sentimento inferido do texto e a faixa de `rating` na base sintética.
* **Onde o léxico falha:** A abordagem falha sempre que a polaridade depende da composição da frase e não da palavra isolada. Por exemplo, na frase *"pessimo quebrou rapido nao recomendo"*, o léxico depende de tokens negativos explícitos (`pessimo`, `quebrou`, `ruim`); se um cliente escrevesse *"nao recomendo este produto"* sem adjetivos negativos fortes, um léxico baseado apenas em palavras positivas (`recomendo` > 0) sem tratamento de negação (`nao`) classificaria erroneamente uma avaliação de `rating = 1` como positiva. O mesmo ocorre em elogios com negação dupla (*"nao tenho do que reclamar"*, `rating = 5`) ou avaliações neutras (`rating = 3`) que misturam elogios e críticas (*"otima entrega, mas produto fraco"*).

---

## 4. Por que `event_type_idx` Não Pode Ser Usada como Feature

A coluna `event_type_idx` presente em `features.parquet` **não pode ser utilizada como variável preditora (`X`)** no treinamento do modelo de Machine Learning devido à ocorrência direta de **vazamento de dados (*data leakage*)**.

* **Mecanismo do vazamento:** Conforme implementado na função `derivar_features` de `gerar_dados.py`, tanto a *feature* `event_type_idx` quanto a variável-alvo (`label`) `converteu` são calculadas deterministicamente a partir do mesmo campo original `event_type`:
  * `event_type == 'view'` $\rightarrow$ `event_type_idx = 0` e `converteu = 0`
  * `event_type == 'add_to_cart'` $\rightarrow$ `event_type_idx = 1` e `converteu = 0`
  * `event_type == 'purchase'` $\rightarrow$ `event_type_idx = 2` e `converteu = 1`
* **Consequência prática:** Existe uma bijeção perfeita (`event_type_idx == 2` $\iff$ `converteu == 1`). Incluir `event_type_idx` no treino equivale a entregar a resposta dentro da pergunta: a árvore de decisão criaria uma única regra trivial (`se event_type_idx > 1.5 então converteu = 1`), atingindo **100% de acurácia artificial** nos testes offline, mas sendo completamente inútil em produção — pois no momento em que o sistema precisa prever se um usuário vai comprar (durante uma visualização ou no carrinho), o evento futuro de compra ainda não aconteceu.

---

## 5. Limitações da Abordagem de Sentimento e Melhorias para Produção

### Limitações da Abordagem Atual (Léxico Fixo)

1. **Vocabulário fechado (*Out-of-Vocabulary — OOV*):** Qualquer palavra, gíria, abreviação de internet (*"top"*, *"show"*, *"pq"*, *"n gostei"*) ou erro ortográfico (*"otimo"* sem acento, *"pessimu"*) que não esteja explicitamente cadastrado no dicionário é sumariamente ignorado.
2. **Insensibilidade a contexto, negação e modificadores:** O modelo trata o texto como um saco de palavras (*Bag-of-Words*) sem ordem sintática, falhando diante de inversores de polaridade (*"nao gostei"*), intensificadores (*"muito bom"* vs. *"pouco bom"*) e sarcasmo/ironia (*"excelente, quebrou no primeiro dia"*).
3. **Ausência de pesos graduais e análise por aspecto:** Todas as palavras cadastradas possuem peso discreto uniforme, sem distinguir intensidade emocional ou identificar a qual atributo do produto a crítica se refere (ex.: elogio ao produto vs. reclamação da entrega).

### Arquitetura Recomendada para Produção

Para substituir o léxico estático em um ambiente produtivo da MercadoFacil, recomenda-se evoluir em duas frentes complementares:

1. **Baseline Leve e Contextualizado (VADER adaptado ao Português / Léxico com Regras Sintáticas):** Para inferência de baixíssima latência e baixo custo computacional em streaming, utilizar modelos baseados em regras sensíveis a pontuação, caixa alta, intensificadores e janelas de negação (como o **VADER** com léxico PT-BR ou **LeIA**).
2. **Modelos Transformers Pré-treinados com *Fine-Tuning* (BERTimbau / RoBERTa PT-BR):** Para máxima precisão semântica em produção, realizar o ajuste fino (*fine-tuning*) de um modelo baseado em arquitetura Transformer treinado em português — como o **BERTimbau (`neuralmind/bert-base-portuguese-cased`)** — utilizando os próprios pares históricos `(text, rating)` da MercadoFacil como supervisão. O mecanismo de autoatenção (*self-attention*) captura naturalmente negações, ironia, variações morfológicas e sentimento por aspecto, podendo ser servido em lote no Spark/AWS Glue ou em tempo real via endpoint dedicado.
