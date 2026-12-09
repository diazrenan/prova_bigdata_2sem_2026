import argparse
import json
import os
import sys
from pyspark.sql import SparkSession

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import dw
import ml
import nlp
import nosql
import rdd
import sql
import stream


def main():
    parser = argparse.ArgumentParser(description="Orquestrador do pipeline completo de dados.")
    parser.add_argument("--input", required=True, help="Diretório contendo os arquivos de entrada da amostra")
    parser.add_argument("--output", default="pipeline_summary.json", help="Caminho do arquivo JSON consolidado")
    args = parser.parse_args()

    events_jsonl_path = os.path.join(args.input, "events.jsonl")
    products_json_path = os.path.join(args.input, "products.json")
    features_parquet_path = os.path.join(args.input, "features.parquet")
    reviews_jsonl_path = os.path.join(args.input, "reviews.jsonl")

    # Cria uma única SparkSession compartilhada entre stream, rdd e sql
    spark = (
        SparkSession.builder
        .appName("PipelineCompleto")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        # 1. Estágio stream -> event_counts (compartilhando SparkSession)
        event_counts = stream.run(events_jsonl_path, spark=spark)

        # 2. Estágio nosql -> products_por_categoria
        products_por_categoria = nosql.run(products_json_path)

        # 3. Estágio rdd -> usuarios_com_receita (compartilhando SparkContext subjacente)
        user_revenues = rdd.run(events_jsonl_path, sc=spark.sparkContext)
        usuarios_com_receita = int(len(user_revenues))

        # 4. Estágios sql + dw -> categorias_ranqueadas e top_category (compartilhando SparkSession)
        category_revenues = sql.run(args.input, spark=spark)
        ranked_categories = dw.run_from_rows(category_revenues)
        categorias_ranqueadas = [row["category"] for row in ranked_categories]
        top_category = categorias_ranqueadas[0] if categorias_ranqueadas else ""

        # 5. Estágio ml -> ml_accuracy
        ml_accuracy = ml.run(features_parquet_path)

        # 6. Estágio nlp -> sentiment_counts (sempre com as 3 chaves: neg, neu, pos)
        nlp_results = nlp.run(reviews_jsonl_path)
        sentiment_counts = {"neg": 0, "neu": 0, "pos": 0}
        for _, _, sentiment in nlp_results:
            if sentiment in sentiment_counts:
                sentiment_counts[sentiment] += 1

    finally:
        # Encerra o Spark uma única vez ao final de todos os estágios Spark
        spark.stop()

    summary = {
        "categorias_ranqueadas": categorias_ranqueadas,
        "event_counts": event_counts,
        "ml_accuracy": ml_accuracy,
        "products_por_categoria": products_por_categoria,
        "sentiment_counts": sentiment_counts,
        "top_category": top_category,
        "usuarios_com_receita": usuarios_com_receita,
    }

    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(args.output, mode="w", encoding="utf-8") as outfile:
        json.dump(summary, outfile, ensure_ascii=False, indent=2, sort_keys=True)
        outfile.write("\n")


if __name__ == "__main__":
    main()