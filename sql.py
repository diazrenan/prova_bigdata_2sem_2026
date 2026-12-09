import argparse
import csv
import os
from pyspark.sql import SparkSession


def run(input_dir, spark=None):
    """Executa agregação Spark SQL e retorna lista de dicts [{'category': str, 'revenue': float}]."""
    own_spark = spark is None
    if own_spark:
        spark = (
            SparkSession.builder
            .appName("RevenueByCategorySQL")
            .master("local[*]")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")

    try:
        events = spark.read.parquet(os.path.join(input_dir, "events.parquet"))
        products = spark.read.parquet(os.path.join(input_dir, "products.parquet"))

        events.createOrReplaceTempView("events")
        products.createOrReplaceTempView("products")

        query = """
            SELECT p.category, SUM(e.price) AS revenue
            FROM events e
            JOIN products p ON e.product_id = p.product_id
            WHERE e.event_type = 'purchase'
            GROUP BY p.category
            ORDER BY p.category ASC
        """
        result_rows = spark.sql(query).collect()

        return [
            {
                "category": row["category"],
                "revenue": float(row["revenue"]) if row["revenue"] is not None else 0.0,
            }
            for row in result_rows
        ]
    finally:
        if own_spark:
            spark.stop()


def main():
    parser = argparse.ArgumentParser(description="Cálculo de receita por categoria usando Spark SQL.")
    parser.add_argument("--input", required=True, help="Diretório contendo events.parquet e products.parquet")
    parser.add_argument("--output", default="revenue_by_category.csv", help="Caminho do arquivo CSV de saída")
    args = parser.parse_args()

    rows = run(args.input)

    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(args.output, mode="w", encoding="utf-8", newline="\n") as outfile:
        writer = csv.writer(outfile, lineterminator="\n")
        writer.writerow(["category", "revenue"])
        for row in rows:
            writer.writerow([row["category"], f"{round(row['revenue'], 2):.2f}"])


if __name__ == "__main__":
    main()