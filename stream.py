import argparse
import csv
import os
import shutil
import tempfile
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


def run(input_path, spark=None):
    """Executa contagem via Structured Streaming e retorna dict {event_type: count} ordenado."""
    own_spark = spark is None
    if own_spark:
        spark = (
            SparkSession.builder
            .appName("EventTypeStructuredStreaming")
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")

    checkpoint_dir = tempfile.mkdtemp(prefix="spark_stream_chk_")
    tmp_input_dir = None

    try:
        effective_input = input_path
        if os.path.isfile(effective_input):
            tmp_input_dir = tempfile.mkdtemp(prefix="spark_stream_in_")
            shutil.copy2(effective_input, tmp_input_dir)
            effective_input = tmp_input_dir

        schema = StructType([
            StructField("event_type", StringType(), True),
        ])

        events_stream = (
            spark.readStream
            .option("mode", "PERMISSIVE")
            .schema(schema)
            .json(effective_input)
        )

        counts_stream = (
            events_stream
            .filter(F.col("event_type").isNotNull())
            .groupBy("event_type")
            .agg(F.count("*").cast("long").alias("count"))
        )

        query = (
            counts_stream.writeStream
            .outputMode("complete")
            .format("memory")
            .queryName("event_counts_table")
            .option("checkpointLocation", checkpoint_dir)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

        result_rows = (
            spark.sql("SELECT event_type, `count` FROM event_counts_table ORDER BY event_type ASC")
            .collect()
        )

        return {row["event_type"]: int(row["count"]) for row in result_rows}

    finally:
        try:
            spark.catalog.dropTempView("event_counts_table")
        except Exception:
            pass
        if own_spark:
            spark.stop()
        shutil.rmtree(checkpoint_dir, ignore_errors=True)
        if tmp_input_dir:
            shutil.rmtree(tmp_input_dir, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description="Contagem de eventos via Spark Structured Streaming.")
    parser.add_argument("--input", required=True, help="Caminho do arquivo JSONL ou diretório de entrada")
    parser.add_argument("--output", default="event_counts.csv", help="Caminho do arquivo CSV de saída")
    args = parser.parse_args()

    event_counts = run(args.input)

    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(args.output, mode="w", encoding="utf-8", newline="\n") as outfile:
        writer = csv.writer(outfile, lineterminator="\n")
        writer.writerow(["event_type", "count"])
        for event_type, count in sorted(event_counts.items()):
            writer.writerow([event_type, count])


if __name__ == "__main__":
    main()