import argparse
import csv
import os


def run_from_rows(rows):
    """Recebe lista de dicts [{'category': str, 'revenue': float}] e retorna Top 5 ranqueado."""
    sorted_rows = sorted(rows, key=lambda x: (-float(x["revenue"]), x["category"]))
    top_rows = sorted_rows[:5]

    ranked = []
    for i, row in enumerate(top_rows):
        ranked.append({
            "category": row["category"],
            "revenue": round(float(row["revenue"]), 2),
            "rank": i + 1,
        })
    return ranked


def run(input_path):
    """Lê revenue_by_category.csv e retorna Top 5 ranqueado."""
    rows = []
    with open(input_path, mode="r", encoding="utf-8") as infile:
        reader = csv.DictReader(infile)
        for row in reader:
            rows.append({
                "category": row["category"],
                "revenue": float(row["revenue"]),
            })
    return run_from_rows(rows)


def main():
    parser = argparse.ArgumentParser(description="Seleção e ranqueamento das Top 5 categorias por receita (Data Warehouse).")
    parser.add_argument("--input", default="revenue_by_category.csv", help="Caminho do arquivo revenue_by_category.csv")
    parser.add_argument("--output", default="top_categories.csv", help="Caminho do arquivo CSV de saída")
    args = parser.parse_args()

    ranked_rows = run(args.input)

    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(args.output, mode="w", encoding="utf-8", newline="\n") as outfile:
        writer = csv.writer(outfile, lineterminator="\n")
        writer.writerow(["category", "revenue", "rank"])
        for row in ranked_rows:
            writer.writerow([row["category"], f"{row['revenue']:.2f}", row["rank"]])


if __name__ == "__main__":
    main()