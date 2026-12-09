-- ============================================================================
-- Modelo Dimensional (Star Schema) — MercadoFacil
-- Dialeto: ANSI SQL / PostgreSQL (compatível com engines analíticas)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. TABELAS DIMENSÃO
-- ----------------------------------------------------------------------------

CREATE TABLE dim_produto (
    sk_produto      INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id      INTEGER NOT NULL UNIQUE,          -- Chave natural (NK)
    title           VARCHAR(255) NOT NULL,
    category        VARCHAR(100) NOT NULL,
    brand           VARCHAR(100) NOT NULL,
    catalog_price   NUMERIC(12, 2) NOT NULL CHECK (catalog_price >= 0)
);

CREATE TABLE dim_usuario (
    sk_usuario      INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id         INTEGER NOT NULL UNIQUE,          -- Chave natural (NK)
    user_bucket     SMALLINT NOT NULL CHECK (user_bucket BETWEEN 0 AND 9)
);

CREATE TABLE dim_tipo_evento (
    sk_tipo_evento      INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_type          VARCHAR(30) NOT NULL UNIQUE,  -- 'view', 'add_to_cart', 'purchase'
    event_description   VARCHAR(100) NOT NULL,
    funnel_stage_order  SMALLINT NOT NULL             -- 1: view, 2: add_to_cart, 3: purchase
);

CREATE TABLE dim_tempo (
    sk_tempo        INTEGER PRIMARY KEY,              -- Formato YYYYMMDDHH (ex: 2024010100)
    full_timestamp  TIMESTAMP NOT NULL,
    calendar_date   DATE NOT NULL,
    year_num        SMALLINT NOT NULL,
    month_num       SMALLINT NOT NULL,
    day_num         SMALLINT NOT NULL,
    day_of_week     SMALLINT NOT NULL,                -- 0 (Dom) a 6 (Sáb)
    hour_of_day     SMALLINT NOT NULL CHECK (hour_of_day BETWEEN 0 AND 23)
);

-- ----------------------------------------------------------------------------
-- 2. TABELAS FATO
-- ----------------------------------------------------------------------------

CREATE TABLE fato_eventos (
    sk_evento           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id            VARCHAR(32) NOT NULL UNIQUE,  -- Dimensão degenerada (NK do evento)
    sk_produto          INTEGER NOT NULL,
    sk_usuario          INTEGER NOT NULL,
    sk_tipo_evento      INTEGER NOT NULL,
    sk_tempo            INTEGER NOT NULL,
    event_price         NUMERIC(12, 2) NOT NULL CHECK (event_price >= 0),
    realized_revenue    NUMERIC(12, 2) NOT NULL CHECK (realized_revenue >= 0),
    price_delta         NUMERIC(12, 2) NOT NULL,      -- event_price - catalog_price
    event_count         SMALLINT NOT NULL DEFAULT 1,
    is_conversion       SMALLINT NOT NULL CHECK (is_conversion IN (0, 1)),

    CONSTRAINT fk_fato_eventos_produto
        FOREIGN KEY (sk_produto) REFERENCES dim_produto (sk_produto),
    CONSTRAINT fk_fato_eventos_usuario
        FOREIGN KEY (sk_usuario) REFERENCES dim_usuario (sk_usuario),
    CONSTRAINT fk_fato_eventos_tipo_evento
        FOREIGN KEY (sk_tipo_evento) REFERENCES dim_tipo_evento (sk_tipo_evento),
    CONSTRAINT fk_fato_eventos_tempo
        FOREIGN KEY (sk_tempo) REFERENCES dim_tempo (sk_tempo)
);

CREATE TABLE fato_avaliacoes (
    sk_avaliacao    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    review_id       VARCHAR(32) NOT NULL UNIQUE,      -- Dimensão degenerada (NK da review)
    sk_produto      INTEGER NOT NULL,
    rating          SMALLINT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    review_count    SMALLINT NOT NULL DEFAULT 1,

    CONSTRAINT fk_fato_avaliacoes_produto
        FOREIGN KEY (sk_produto) REFERENCES dim_produto (sk_produto)
);

-- Índices para aceleração de consultas analíticas (joins e filtros frequentes)
CREATE INDEX idx_fato_eventos_produto     ON fato_eventos (sk_produto);
CREATE INDEX idx_fato_eventos_usuario     ON fato_eventos (sk_usuario);
CREATE INDEX idx_fato_eventos_tipo_evento ON fato_eventos (sk_tipo_evento);
CREATE INDEX idx_fato_eventos_tempo       ON fato_eventos (sk_tempo);
CREATE INDEX idx_fato_avaliacoes_produto  ON fato_avaliacoes (sk_produto);

-- ----------------------------------------------------------------------------
-- 3. CONSULTA ANALÍTICA (Responde à Pergunta de Negócio)
-- ----------------------------------------------------------------------------
-- Objetivo: Ranquear as Top 5 categorias por receita realizada, apresentando
-- participação percentual (share), funil de conversão (views, carrinhos,
-- compras), ticket médio, variação média de preço em relação ao catálogo e a
-- nota média de avaliação (drilling across com fato_avaliacoes).

WITH metricas_eventos AS (
    SELECT
        p.category,
        COUNT(*)                                                       AS total_eventos,
        SUM(CASE WHEN te.event_type = 'view' THEN 1 ELSE 0 END)        AS qtd_views,
        SUM(CASE WHEN te.event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS qtd_carrinhos,
        SUM(f.is_conversion)                                           AS qtd_compras,
        ROUND(
            SUM(f.is_conversion)::NUMERIC / NULLIF(COUNT(*), 0) * 100,
            2
        )                                                              AS taxa_conversao_pct,
        ROUND(SUM(f.realized_revenue), 2)                              AS receita_total,
        ROUND(
            AVG(CASE WHEN f.is_conversion = 1 THEN f.realized_revenue END),
            2
        )                                                              AS ticket_medio,
        ROUND(
            AVG(CASE WHEN f.is_conversion = 1 THEN f.price_delta END),
            2
        )                                                              AS variacao_media_catalogo
    FROM fato_eventos f
    INNER JOIN dim_produto p
        ON f.sk_produto = p.sk_produto
    INNER JOIN dim_tipo_evento te
        ON f.sk_tipo_evento = te.sk_tipo_evento
    GROUP BY p.category
),
metricas_avaliacoes AS (
    SELECT
        p.category,
        COUNT(a.sk_avaliacao)            AS total_avaliacoes,
        ROUND(AVG(a.rating)::NUMERIC, 2) AS nota_media_avaliacao
    FROM fato_avaliacoes a
    INNER JOIN dim_produto p
        ON a.sk_produto = p.sk_produto
    GROUP BY p.category
),
ranking_categorias AS (
    SELECT
        me.category,
        me.receita_total,
        ROW_NUMBER() OVER (ORDER BY me.receita_total DESC, me.category ASC) AS rank_receita,
        ROUND(
            me.receita_total / NULLIF(SUM(me.receita_total) OVER (), 0) * 100,
            2
        ) AS pct_share_receita,
        me.qtd_views,
        me.qtd_carrinhos,
        me.qtd_compras,
        me.taxa_conversao_pct,
        me.ticket_medio,
        me.variacao_media_catalogo,
        COALESCE(ma.total_avaliacoes, 0) AS total_avaliacoes,
        ma.nota_media_avaliacao
    FROM metricas_eventos me
    LEFT JOIN metricas_avaliacoes ma
        ON me.category = ma.category
)
SELECT
    rank_receita,
    category,
    receita_total,
    pct_share_receita,
    qtd_views,
    qtd_carrinhos,
    qtd_compras,
    taxa_conversao_pct,
    ticket_medio,
    variacao_media_catalogo,
    total_avaliacoes,
    nota_media_avaliacao
FROM ranking_categorias
WHERE rank_receita <= 5
ORDER BY rank_receita ASC, category ASC;