# viz.py
import argparse
import csv
import os


def main():
    parser = argparse.ArgumentParser(description="Prepara dataset para visualização com percentual de participação (pct_share).")
    parser.add_argument("--input", default="top_categories.csv", help="Caminho do arquivo top_categories.csv")
    parser.add_argument("--output", default="dashboard_dataset.csv", help="Caminho do arquivo CSV de saída")
    args = parser.parse_args()

    rows = []

    # 1. Leitura do CSV de entrada em UTF-8 (category, revenue float, rank int)
    with open(args.input, mode="r", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        for row in reader:
            rows.append({
                "category": row["category"],
                "revenue": float(row["revenue"]),
                "rank": int(row["rank"]),
            })

    # Garantir ordenação por rank crescente
    rows.sort(key=lambda x: x["rank"])

    # 2. Calcular a soma total de revenue presente no arquivo de entrada
    total_revenue = sum(row["revenue"] for row in rows)

    # 3, 4 e 5. Calcular pct_share e formatar campos
    output_rows = []
    for row in rows:
        revenue = row["revenue"]
        rank = int(row["rank"])
        pct_share = (revenue / total_revenue * 100.0) if total_revenue > 0 else 0.0

        formatted_revenue = f"{round(revenue, 2):.2f}"
        formatted_pct_share = f"{round(pct_share, 2):.2f}"

        output_rows.append((row["category"], formatted_revenue, rank, formatted_pct_share))

    # Garantir que o diretório de destino exista
    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    # 6. Escrita do CSV em UTF-8 com terminador LF (\n)
    with open(args.output, mode="w", encoding="utf-8", newline="\n") as outfile:
        writer = csv.writer(outfile, lineterminator="\n")
        writer.writerow(["category", "revenue", "rank", "pct_share"])
        writer.writerows(output_rows)


if __name__ == "__main__":
    main()