# Modelo Dimensional — MercadoFacil

## 1. Pergunta de Negócio

O modelo dimensional foi projetado para responder à seguinte questão estratégica da diretoria comercial e de operações da MercadoFacil:

> **"Qual é o desempenho de receita realizada, volume de conversão (compras vs. visualizações e adições ao carrinho), ticket médio e variação em relação ao preço de catálogo por categoria, marca, produto e período (data/hora), e como a percepção de qualidade dos clientes (avaliações) se relaciona com o faturamento das categorias líderes?"**

Em termos práticos, o Data Warehouse permite identificar:
1. Quais categorias e marcas concentram a maior receita e participação (*share*) no marketplace (alimentando diretamente o ranking Top 5 do estágio `dw` e o dashboard do estágio `viz`).
2. Onde ocorrem gargalos no funil de conversão (`view` → `add_to_cart` → `purchase`).
3. O impacto de variações promocionais/dinâmicas de preço (`price` praticado no evento vs. `catalog_price` do produto) na efetivação de compras.

---

## 2. Grão da Tabela Fato

O **grão** (nível máximo de detalhamento) da tabela fato principal (`fato_eventos`) é **um evento individual de interação de um usuário com um produto em um instante específico no tempo** (`1 linha = 1 registro de events.jsonl / events.parquet`, identificado univocamente por `event_id`).

* **Por que este grão?** Como o volume de eventos é a fonte transacional mais granular do e-commerce (escala de milhões de registros, com timestamps a cada 60 segundos na base determinística), manter o grão no nível atômico do evento preserva total flexibilidade analítica. A partir dele, é possível agregar tanto o funil completo (`view`, `add_to_cart`, `purchase`) quanto filtrar apenas vendas (`purchase`) para calcular receita sem perda de informação.
* **Grão complementar (Avaliações):** Para integrar os dados de `reviews.jsonl` sem gerar produto cartesiano (*fan-out*) com os eventos de clique/compra, adota-se uma segunda tabela fato sem aditividade financeira (`fato_avaliacoes`), cujo grão é **uma avaliação individual submetida para um produto** (`1 linha = 1 review_id`).

---

## 3. Tabelas (Esquema Estrela — *Star Schema*)

O modelo segue a arquitetura **Star Schema**, composta por duas tabelas fato centrais e quatro dimensões compartilhadas (*conformed dimensions*):

### Tabelas Fato
1. **`fato_eventos`**: Registra cada interação do usuário no marketplace (visualização, adição ao carrinho ou compra), contendo as chaves estrangeiras para as dimensões e as métricas financeiras e de funil.
2. **`fato_avaliacoes`**: Registra as avaliações (`rating` de 1 a 5) dos produtos, permitindo cruzar satisfação do cliente com o desempenho de vendas por produto, marca e categoria.

### Tabelas Dimensão
1. **`dim_produto`**: Descreve o catálogo de produtos da MercadoFacil (`product_id`, `title`, `category`, `brand`, `catalog_price`), consolidando a hierarquia `Categoria > Marca > Produto`.
2. **`dim_usuario`**: Representa os consumidores registrados na plataforma (`user_id`, `user_bucket` — segmento de 0 a 9 utilizado na modelagem analítica/ML).
3. **`dim_tipo_evento`**: Dimensão de domínio fechado que classifica a etapa do funil de vendas (`event_type`: `view`, `add_to_cart`, `purchase`), sua descrição e peso/ordem no funil (`funnel_stage_order`: 1, 2, 3).
4. **`dim_tempo`**: Dimensão calendário e horária derivada do campo `ts` (epoch em segundos), permitindo análises temporais por data completa, ano, mês, dia, dia da semana e hora do dia.

---

## 4. Chaves e Relacionamentos

A identificação dos registros e a integridade referencial seguem boas práticas de Data Warehousing:

* **Chaves Substitutas (*Surrogate Keys* — `SK`)**: Todas as tabelas dimensão possuem uma chave primária inteira autoincremental/sequencial (`sk_produto`, `sk_usuario`, `sk_tipo_evento`, `sk_tempo`). Isso isola o Data Warehouse de mudanças nos sistemas transacionais e otimiza joins numéricos.
* **Chaves Naturais (*Natural Keys* — `NK`)**: Os identificadores originais da fonte (`product_id`, `user_id`, `event_type`, `event_id`, `review_id`) são mantidos nas tabelas como atributos de negócio (e dimensões degeneradas nas fatos) para rastreabilidade e auditoria junto à camada *Silver*.
* **Relacionamentos (`1:N`)**:
  * `dim_produto (1) ──< (N) fato_eventos` via `sk_produto`
  * `dim_usuario (1) ──< (N) fato_eventos` via `sk_usuario`
  * `dim_tipo_evento (1) ──< (N) fato_eventos` via `sk_tipo_evento`
  * `dim_tempo (1) ──< (N) fato_eventos` via `sk_tempo`
  * `dim_produto (1) ──< (N) fato_avaliacoes` via `sk_produto`

---

## 5. Medidas

### Na `fato_eventos`
* **`event_price` (Aditiva para compras):** Valor monetário registrado no evento (`price`). Quando filtrado por `event_type = 'purchase'`, sua soma (`SUM`) representa a **Receita Bruta Realizada**.
* **`realized_revenue` (Aditiva):** Medida derivada na carga do DW igual a `event_price` quando `event_type = 'purchase'` e `0.00` nos demais eventos. Facilita somatórios diretos de receita sem risco de somar valores de meras visualizações.
* **`price_delta` (Aditiva):** Diferença entre o preço praticado no evento e o preço base de catálogo (`event_price - catalog_price`), medindo descontos ou acréscimos aplicados.
* **`event_count` (Aditiva):** Contador unitário (`1` por linha) para contabilizar volume total de eventos, visualizações, adições ao carrinho e pedidos concluídos.
* **`is_conversion` (Aditiva):** Indicador binário (`1` se `purchase`, `0` caso contrário) que permite calcular diretamente a **Taxa de Conversão** (`SUM(is_conversion) / COUNT(*)`).

### Na `fato_avaliacoes`
* **`rating` (Não-aditiva / Semi-aditiva):** Nota atribuída de 1 a 5, analisada por meio de média (`AVG(rating)`), mediana ou distribuição de frequência.
* **`review_count` (Aditiva):** Contador unitário (`1` por linha) para totalizar o volume de avaliações por produto/categoria.

---

## 6. Justificativa do Modelo

1. **Alinhamento direto com os pipelines `sql`, `dw` e `viz`:** O esquema estrela coloca `category` e `brand` diretamente na `dim_produto` (desnormalizada), permitindo que consultas de receita por categoria e o ranqueamento Top 5 (`DENSE_RANK` / `RANK`) sejam executados com um único `JOIN` simples entre `fato_eventos` e `dim_produto`, garantindo baixa latência tanto em bancos relacionais quanto em motores colunares na nuvem (AWS Athena sobre Parquet).
2. **Prevenção de distorções de agregação (*Fan-out*):** Eventos (`events`) e avaliações (`reviews`) possuem granularidades e cardinalidades distintas ligadas ao mesmo `product_id`. Ao separá-los em duas tabelas fato conectadas à mesma `dim_produto` (*drilling across*), evita-se a multiplicação indevida de receitas caso um produto possua múltiplas avaliações.
3. **Semântica financeira segura:** Nos dados brutos da MercadoFacil, eventos do tipo `view` e `add_to_cart` também carregam o campo `price`. A inclusão de `dim_tipo_evento` combinada à medida explícita `realized_revenue` impede erros analíticos comuns (como somar o preço de visualizações ao faturamento) e suporta análises de elasticidade de preço (`price_delta`) e funil de conversão.