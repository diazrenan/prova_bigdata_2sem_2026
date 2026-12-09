import argparse
import csv
import os
from collections import defaultdict


def map_phase(lines):
    """Transforma cada palavra em um par (palavra, 1)."""
    mapped = []
    for line in lines:
        words = line.split()
        for word in words:
            mapped.append((word, 1))
    return mapped


def shuffle_group_phase(mapped):
    """Agrupa os valores pela palavra."""
    grouped = defaultdict(list)
    for word, count in mapped:
        grouped[word].append(count)
    return grouped


def reduce_phase(grouped):
    """Soma os valores de cada grupo."""
    reduced = []
    for word, counts in grouped.items():
        reduced.append((word, int(sum(counts))))
    return reduced


def main():
    parser = argparse.ArgumentParser(description="Executa contagem de palavras estilo MapReduce.")
    parser.add_argument("--input", default="titles.txt", help="Caminho do arquivo de entrada (padrão: titles.txt)")
    parser.add_argument("--output", default="wordcount.csv", help="Caminho do arquivo CSV de saída (padrão: wordcount.csv)")
    args = parser.parse_args()

    with open(args.input, mode="r", encoding="utf-8") as infile:
        lines = infile.readlines()

    mapped = map_phase(lines)
    grouped = shuffle_group_phase(mapped)
    reduced = reduce_phase(grouped)

    sorted_results = sorted(reduced, key=lambda x: (-x[1], x[0]))

    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(args.output, mode="w", encoding="utf-8", newline="\n") as outfile:
        writer = csv.writer(outfile, lineterminator="\n")
        writer.writerow(["word", "count"])
        writer.writerows(sorted_results)


if __name__ == "__main__":
    main()