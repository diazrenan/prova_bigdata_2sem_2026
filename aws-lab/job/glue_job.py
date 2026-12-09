import argparse
import os
import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Detecção de ambiente: AWS Glue vs Execução Local
try:
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions

    IS_GLUE = True
except ImportError:
    IS_GLUE = False


# ==============================================================================
# 1. SCHEMAS EXPLÍCITOS (StructType)
# ==============================================================================

EVENTS_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("ts", LongType(), True),
])

PRODUCTS_SCHEMA = StructType([
    StructField("product_id", IntegerType(), True),
    StructField("category", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("title", StringType(), True),
])

VALID_EVENT_TYPES = ("view", "add_to_cart", "purchase")


# ==============================================================================
# 2. CONFIGURAÇÃO DE ARGUMENTOS E CAMINHOS
# ==============================================================================

def parse_paths():
    """Resolve caminhos de entrada/saída e retorna (paths, glue_args)."""
    if IS_GLUE:
        glue_args = getResolvedOptions(sys.argv, ["JOB_NAME", "bucket_name"])
        bucket = glue_args["bucket_name"].rstrip("/")
        base_uri = f"s3://{bucket}"
        paths = {
            "job_name": glue_args["JOB_NAME"],
            "raw_dir": f"{base_uri}/raw",
            "silver_dir": f"{base_uri}/silver",
            "gold_dir": f"{base_uri}/gold",
            "quarentena_dir": f"{base_uri}/quarentena",
        }
        return paths, glue_args

    parser = argparse.ArgumentParser(
        description="Pipeline ETL Medallion (Raw -> Silver -> Gold + Quarentena) para AWS Glue e Local."
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Diretório de entrada contendo events.jsonl e products.json (camada raw)",
    )
    parser.add_argument(
        "--output",
        required=True,
        help="Diretório base de saída onde serão gravadas silver/, gold/ e quarentena/",
    )
    args = parser.parse_args()

    out_base = args.output.rstrip("/\\")
    paths = {
        "job_name": "mercadofacil-etl-local",
        "raw_dir": args.input.rstrip("/\\"),
        "silver_dir": os.path.join(out_base, "silver"),
        "gold_dir": os.path.join(out_base, "gold"),
        "quarentena_dir": os.path.join(out_base, "quarentena"),
    }
    return paths, None


# ==============================================================================
# 3. PROCESSAMENTO RAW -> SILVER + QUARENTENA
# ==============================================================================

def process_raw_to_silver(spark, raw_dir, silver_dir, quarentena_dir):
    """Aplica schema explícito, regras de qualidade e grava Silver e Quarentena."""
    events_path = f"{raw_dir}/events.jsonl"
    products_path = f"{raw_dir}/products.json"

    # Leitura com schema explícito (StructType)
    df_events_raw = (
        spark.read
        .schema(EVENTS_SCHEMA)
        .json(events_path)
    )

    df_products_raw = (
        spark.read
        .schema(PRODUCTS_SCHEMA)
        .option("multiline", "true")
        .json(products_path)
    )

    # --------------------------------------------------------------------------
    # Validação de Eventos (Regras 2, 3, 4, 5 e 6)
    # --------------------------------------------------------------------------
    has_null_required = (
        F.col("event_id").isNull()
        | (F.trim(F.col("event_id")) == "")
        | F.col("user_id").isNull()
        | F.col("product_id").isNull()
        | F.col("event_type").isNull()
        | F.col("price").isNull()
        | F.col("ts").isNull()
    )

    invalid_event_type = ~F.col("event_type").isin(*VALID_EVENT_TYPES)
    invalid_price = F.col("price") <= 0.0

    # Atribui motivo de rejeição para registros que violam regras de negócio/integridade
    df_evaluated = df_events_raw.withColumn(
        "motivo_rejeicao",
        F.when(has_null_required, F.lit("campo_obrigatorio_nulo"))
        .when(invalid_event_type, F.lit("event_type_invalido"))
        .when(invalid_price, F.lit("price_menor_ou_igual_a_zero"))
        .otherwise(F.lit(None).cast(StringType())),
    )

    # Separa rejeitados iniciais (nulos, tipo inválido, preço <= 0)
    df_rejected_rules = df_evaluated.filter(F.col("motivo_rejeicao").isNotNull())

    # Candidatos válidos passam pela deduplicação por event_id (mantém apenas 1)
    df_candidates = df_evaluated.filter(F.col("motivo_rejeicao").isNull()).drop("motivo_rejeicao")

    window_dedup = Window.partitionBy("event_id").orderBy(F.col("ts").asc())
    df_ranked = df_candidates.withColumn("_rn", F.row_number().over(window_dedup))

    # Duplicatas excedentes também vão para quarentena com motivo explícito
    df_rejected_dups = (
        df_ranked
        .filter(F.col("_rn") > 1)
        .drop("_rn")
        .withColumn("motivo_rejeicao", F.lit("event_id_duplicado"))
    )

    df_events_silver = df_ranked.filter(F.col("_rn") == 1).drop("_rn")
    df_quarentena_events = df_rejected_rules.unionByName(df_rejected_dups)

    # --------------------------------------------------------------------------
    # Validação de Produtos (Regras de integridade + Quarentena)
    # --------------------------------------------------------------------------
    prod_id_null = F.col("product_id").isNull()
    prod_category_invalid = F.col("category").isNull() | (F.trim(F.col("category")) == "")
    prod_price_invalid = F.col("price").isNull() | (F.col("price") <= 0.0)

    df_prod_evaluated = df_products_raw.withColumn(
        "motivo_rejeicao",
        F.when(prod_id_null, F.lit("product_id_nulo"))
        .when(prod_category_invalid, F.lit("category_nula_ou_vazia"))
        .when(prod_price_invalid, F.lit("price_nulo_ou_menor_ou_igual_a_zero"))
        .otherwise(F.lit(None).cast(StringType())),
    )

    df_prod_rejected_rules = df_prod_evaluated.filter(F.col("motivo_rejeicao").isNotNull())
    df_prod_candidates = df_prod_evaluated.filter(F.col("motivo_rejeicao").isNull()).drop("motivo_rejeicao")

    window_prod = Window.partitionBy("product_id").orderBy(F.col("title").asc())
    df_prod_ranked = df_prod_candidates.withColumn("_rn", F.row_number().over(window_prod))

    df_prod_rejected_dups = (
        df_prod_ranked
        .filter(F.col("_rn") > 1)
        .drop("_rn")
        .withColumn("motivo_rejeicao", F.lit("product_id_duplicado"))
    )

    df_products_silver = df_prod_ranked.filter(F.col("_rn") == 1).drop("_rn")
    df_quarentena_products = df_prod_rejected_rules.unionByName(df_prod_rejected_dups)

    # Escrita da camada SILVER e QUARENTENA em Parquet com overwrite
    df_events_silver.write.mode("overwrite").parquet(f"{silver_dir}/events")
    df_products_silver.write.mode("overwrite").parquet(f"{silver_dir}/products")
    df_quarentena_events.write.mode("overwrite").parquet(f"{quarentena_dir}/events")
    df_quarentena_products.write.mode("overwrite").parquet(f"{quarentena_dir}/products")

    return df_events_silver, df_products_silver


# ==============================================================================
# 4. PROCESSAMENTO SILVER -> GOLD (2 TABELAS ANALÍTICAS)
# ==============================================================================

def process_silver_to_gold(df_events_silver, df_products_silver, gold_dir):
    """Gera as tabelas analíticas na camada Gold em formato Parquet."""
    # Tabela Gold 1: receita_por_categoria (mesma regra de negócio do sql.py)
    df_receita_por_categoria = (
        df_events_silver.alias("e")
        .join(df_products_silver.alias("p"), on="product_id", how="inner")
        .filter(F.col("e.event_type") == "purchase")
        .groupBy(F.col("p.category"))
        .agg(F.round(F.sum(F.col("e.price")), 2).alias("revenue"))
        .orderBy(F.col("p.category").asc())
    )

    # Tabela Gold 2: funil_conversao_categoria (métricas de funil, pedidos e ticket médio)
    df_funil_categoria = (
        df_events_silver.alias("e")
        .join(df_products_silver.alias("p"), on="product_id", how="inner")
        .groupBy(F.col("p.category"))
        .agg(
            F.count("*").alias("total_eventos"),
            F.sum(F.when(F.col("e.event_type") == "view", 1).otherwise(0)).alias("total_views"),
            F.sum(F.when(F.col("e.event_type") == "add_to_cart", 1).otherwise(0)).alias("total_carrinhos"),
            F.sum(F.when(F.col("e.event_type") == "purchase", 1).otherwise(0)).alias("total_compras"),
            F.round(
                F.sum(F.when(F.col("e.event_type") == "purchase", F.col("e.price")).otherwise(0.0)),
                2,
            ).alias("receita_total"),
            F.round(
                F.avg(F.when(F.col("e.event_type") == "purchase", F.col("e.price"))),
                2,
            ).alias("ticket_medio"),
        )
        .withColumn(
            "taxa_conversao_pct",
            F.round((F.col("total_compras") / F.col("total_eventos")) * 100.0, 2),
        )
        .orderBy(F.col("receita_total").desc(), F.col("p.category").asc())
    )

    df_receita_por_categoria.write.mode("overwrite").parquet(f"{gold_dir}/receita_por_categoria")
    df_funil_categoria.write.mode("overwrite").parquet(f"{gold_dir}/funil_conversao_categoria")


# ==============================================================================
# 5. PONTO DE ENTRADA (ENTRYPOINT)
# ==============================================================================

def main():
    paths, glue_args = parse_paths()

    spark = (
        SparkSession.builder
        .appName(paths["job_name"])
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    glue_job = None
    if IS_GLUE and glue_args is not None:
        glue_context = GlueContext(spark.sparkContext)
        glue_job = Job(glue_context)
        glue_job.init(glue_args["JOB_NAME"], glue_args)

    try:
        df_events_silver, df_products_silver = process_raw_to_silver(
            spark=spark,
            raw_dir=paths["raw_dir"],
            silver_dir=paths["silver_dir"],
            quarentena_dir=paths["quarentena_dir"],
        )
        process_silver_to_gold(
            df_events_silver=df_events_silver,
            df_products_silver=df_products_silver,
            gold_dir=paths["gold_dir"],
        )

        if glue_job is not None:
            glue_job.commit()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()