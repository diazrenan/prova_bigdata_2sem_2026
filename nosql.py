import argparse
import json
import os
from collections import Counter


def normalize_product(raw_product):
    return {
        "product_id": int(raw_product["product_id"]),
        "category": str(raw_product["category"]),
        "brand": str(raw_product["brand"]),
        "price": float(raw_product["price"]),
        "title": str(raw_product["title"]),
    }


def parse_catalog(raw_json_str):
    data = json.loads(raw_json_str)
    if isinstance(data, list):
        raw_products = data
    elif isinstance(data, dict) and "products" in data:
        raw_products = data["products"]
    else:
        raise ValueError("Formato inválido em products.json.")
    return [normalize_product(item) for item in raw_products]


def print_catalog(products):
    return json.dumps(products, ensure_ascii=False, indent=2, sort_keys=False)


def verify_roundtrip(raw_input_str):
    parsed_x = parse_catalog(raw_input_str)
    roundtrip_x = parse_catalog(print_catalog(parsed_x))
    if roundtrip_x != parsed_x:
        raise AssertionError("Falha no teste de roundtrip: parse(print(parse(x))) != parse(x)")
    return parsed_x


def count_by_category(products):
    counts = Counter(product["category"] for product in products)
    return {category: int(counts[category]) for category in sorted(counts.keys())}


def run(input_path):
    """Executa leitura, round-trip e contagem por categoria retornando dict {categoria: qtd}."""
    with open(input_path, mode="r", encoding="utf-8") as infile:
        raw_input_x = infile.read()
    normalized_products = verify_roundtrip(raw_input_x)
    return count_by_category(normalized_products)


def main():
    parser = argparse.ArgumentParser(description="Processamento NoSQL e contagem por categoria.")
    parser.add_argument("--input", default="products.json", help="Caminho do arquivo products.json")
    parser.add_argument("--output", default="catalog_query.json", help="Caminho do arquivo JSON de saída")
    args = parser.parse_args()

    category_summary = run(args.input)

    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(args.output, mode="w", encoding="utf-8") as outfile:
        json.dump(category_summary, outfile, ensure_ascii=False, indent=2, sort_keys=True)
        outfile.write("\n")


if __name__ == "__main__":
    main()