#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ $# -lt 1 ]; then
    echo "Erro: estágio não informado." >&2
    echo "Uso: $0 <estagio> --input <caminho> [--output <caminho> | --port <porta>]" >&2
    exit 1
fi

ESTAGIO="$1"

PYTHON_BIN="$(command -v python3 || command -v python || true)"
if [ -z "$PYTHON_BIN" ]; then
    echo "Erro: interpretador Python não encontrado no PATH." >&2
    exit 1
fi

case "$ESTAGIO" in
    wordcount)
        "$PYTHON_BIN" "$SCRIPT_DIR/wordcount.py" "${@:2}"
        ;;
    stream)
        "$PYTHON_BIN" "$SCRIPT_DIR/stream.py" "${@:2}"
        ;;
    nosql)
        "$PYTHON_BIN" "$SCRIPT_DIR/nosql.py" "${@:2}"
        ;;
    rdd)
        "$PYTHON_BIN" "$SCRIPT_DIR/rdd.py" "${@:2}"
        ;;
    sql)
        "$PYTHON_BIN" "$SCRIPT_DIR/sql.py" "${@:2}"
        ;;
    ml)
        "$PYTHON_BIN" "$SCRIPT_DIR/ml.py" "${@:2}"
        ;;
    nlp)
        "$PYTHON_BIN" "$SCRIPT_DIR/nlp.py" "${@:2}"
        ;;
    dw)
        "$PYTHON_BIN" "$SCRIPT_DIR/dw.py" "${@:2}"
        ;;
    viz)
        "$PYTHON_BIN" "$SCRIPT_DIR/viz.py" "${@:2}"
        ;;
    pipeline)
        "$PYTHON_BIN" "$SCRIPT_DIR/pipeline.py" "${@:2}"
        ;;
    api)
        "$PYTHON_BIN" "$SCRIPT_DIR/api.py" "${@:2}"
        ;;
    *)
        echo "Erro: estágio desconhecido '$ESTAGIO'." >&2
        exit 1
        ;;
esac