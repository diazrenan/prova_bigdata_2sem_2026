import argparse
import csv
import json
import os

POSITIVOS = {
    "excelente", "adorei", "recomendo", "otima", "rapida",
    "satisfeito", "perfeito", "funcionou", "bem", "gostei",
    "muito", "bastante", "super", "qualidade"
}

NEGATIVOS = {
    "pessimo", "quebrou", "nao", "ruim", "defeito",
    "horrivel", "decepcionado", "fraco", "perda"
}


def classify_review(text):
    words = text.split()
    tokens = int(len(words))

    pos_count = sum(1 for t in words if t in POSITIVOS)
    neg_count = sum(1 for t in words if t in NEGATIVOS)

    if pos_count > neg_count:
        sentiment = "pos"
    elif neg_count > pos_count:
        sentiment = "neg"
    else:
        sentiment = "neu"

    return tokens, sentiment


def run(input_path):
    """Processa reviews.jsonl e retorna lista ordenada de tuplas (review_id, tokens, sentiment)."""
    results = []
    with open(input_path, mode="r", encoding="utf-8") as infile:
        for line in infile:
            line = line.strip()
            if not line:
                continue
            record = json.loads(line)
            review_id = str(record["review_id"])
            text = str(record["text"])
            tokens, sentiment = classify_review(text)
            results.append((review_id, tokens, sentiment))

    results.sort(key=lambda x: x[0])
    return results


def main():
    parser = argparse.ArgumentParser(description="Análise de sentimento baseada em léxico fixo.")
    parser.add_argument("--input", default="reviews.jsonl", help="Caminho do arquivo reviews.jsonl")
    parser.add_argument("--output", default="sentiment.csv", help="Caminho do arquivo CSV de saída")
    args = parser.parse_args()

    results = run(args.input)

    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(args.output, mode="w", encoding="utf-8", newline="\n") as outfile:
        writer = csv.writer(outfile, lineterminator="\n")
        writer.writerow(["review_id", "tokens", "sentiment"])
        writer.writerows(results)


if __name__ == "__main__":
    main()