import argparse
import csv
import json
import os
from pyspark import SparkContext


def run(input_path, sc=None):
    """Executa pipeline RDD e retorna lista de tuplas (user_id, total_revenue) ordenada por user_id."""
    own_sc = sc is None
    if own_sc:
        sc = SparkContext(master="local[*]", appName="RevenueByUser")
        sc.setLogLevel("ERROR")

    try:
        rdd = sc.textFile(input_path)
        rdd_pipeline = (
            rdd.filter(lambda line: line.strip() != "")
            .map(json.loads)
            .filter(lambda e: e.get("event_type") == "purchase")
            .map(lambda e: (int(e["user_id"]), float(e["price"])))
            .reduceByKey(lambda a, b: a + b)
        )
        result = rdd_pipeline.collect()
        return sorted(result, key=lambda x: x[0])
    finally:
        if own_sc:
            sc.stop()


def main():
    parser = argparse.ArgumentParser(description="Cálculo de receita por usuário usando PySpark RDD.")
    parser.add_argument("--input", required=True, help="Caminho do arquivo JSONL de eventos")
    parser.add_argument("--output", default="revenue_by_user.csv", help="Caminho do arquivo CSV de saída")
    args = parser.parse_args()

    sorted_results = run(args.input)
    formatted_rows = [
        (user_id, f"{round(total_revenue, 2):.2f}")
        for user_id, total_revenue in sorted_results
    ]

    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(args.output, mode="w", encoding="utf-8", newline="\n") as outfile:
        writer = csv.writer(outfile, lineterminator="\n")
        writer.writerow(["user_id", "revenue"])
        writer.writerows(formatted_rows)


if __name__ == "__main__":
    main()