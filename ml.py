import argparse
import json
import os
import pandas as pd
from sklearn.metrics import accuracy_score
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier


def run(input_path):
    """Treina DecisionTreeClassifier e retorna acurácia arredondada em 4 casas decimais."""
    df = pd.read_parquet(input_path)

    X = df[["price", "price_ratio", "user_bucket"]]
    y = df["converteu"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.3, random_state=42, shuffle=True
    )

    model = DecisionTreeClassifier(random_state=42)
    model.fit(X_train, y_train)

    acc = accuracy_score(y_test, model.predict(X_test))
    return round(float(acc), 4)


def main():
    parser = argparse.ArgumentParser(description="Treinamento e avaliação de modelo de classificação.")
    parser.add_argument("--input", default="features.parquet", help="Caminho do arquivo features.parquet")
    parser.add_argument("--output", default="ml_metrics.json", help="Caminho do arquivo JSON de saída")
    args = parser.parse_args()

    accuracy = run(args.input)

    output_dir = os.path.dirname(os.path.abspath(args.output))
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    with open(args.output, mode="w", encoding="utf-8") as outfile:
        json.dump({"accuracy": accuracy}, outfile, ensure_ascii=False, indent=2, sort_keys=True)
        outfile.write("\n")


if __name__ == "__main__":
    main()