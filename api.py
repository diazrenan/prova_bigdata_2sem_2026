# api.py
import argparse
import csv
import json
import os
from typing import Any
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from starlette.exceptions import HTTPException as StarletteHTTPException
import uvicorn


class SortedJSONResponse(Response):
    """Resposta JSON em UTF-8 com chaves ordenadas (sort_keys=True)."""
    media_type = "application/json"

    def render(self, content: Any) -> bytes:
        return json.dumps(
            content,
            ensure_ascii=False,
            allow_nan=False,
            indent=2,
            sort_keys=True,
        ).encode("utf-8")


def load_data(input_dir: str) -> dict:
    """Lê todos os arquivos necessários do diretório --input uma única vez na inicialização."""
    rev_path = os.path.join(input_dir, "revenue_by_category.csv")
    top_path = os.path.join(input_dir, "top_categories.csv")
    dash_path = os.path.join(input_dir, "dashboard_dataset.csv")
    summary_path = os.path.join(input_dir, "pipeline_summary.json")

    # 1. revenue_by_category.csv -> ordenado por category, revenue como string "0.00"
    receita_list = []
    receita_map = {}
    with open(rev_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            cat = str(row["category"])
            rev_str = f"{round(float(row['revenue']), 2):.2f}"
            item = {"category": cat, "revenue": rev_str}
            receita_list.append(item)
            receita_map[cat] = item
    receita_list.sort(key=lambda x: x["category"])

    # 2. top_categories.csv -> lido na inicialização conforme requisito
    top_categories_raw = []
    with open(top_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            top_categories_raw.append({
                "category": str(row["category"]),
                "revenue": f"{round(float(row['revenue']), 2):.2f}",
                "rank": int(row["rank"]),
            })
    top_categories_raw.sort(key=lambda x: x["rank"])

    # 3. dashboard_dataset.csv -> rank int, revenue e pct_share como strings "0.00"
    top_categorias = []
    with open(dash_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            top_categorias.append({
                "category": str(row["category"]),
                "revenue": f"{round(float(row['revenue']), 2):.2f}",
                "rank": int(row["rank"]),
                "pct_share": f"{round(float(row['pct_share']), 2):.2f}",
            })
    top_categorias.sort(key=lambda x: x["rank"])

    # 4. pipeline_summary.json
    with open(summary_path, mode="r", encoding="utf-8") as f:
        resumo = json.load(f)

    return {
        "receita_list": receita_list,
        "receita_map": receita_map,
        "top_categories_raw": top_categories_raw,
        "top_categorias": top_categorias,
        "resumo": resumo,
    }


def create_app(data: dict) -> FastAPI:
    app = FastAPI(
        title="Data Pipeline API",
        default_response_class=SortedJSONResponse,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )

    @app.exception_handler(StarletteHTTPException)
    async def custom_http_exception_handler(request: Request, exc: StarletteHTTPException):
        if exc.status_code == 404:
            msg = exc.detail if isinstance(exc.detail, str) and exc.detail != "Not Found" else "Recurso não encontrado."
            return SortedJSONResponse(status_code=404, content={"erro": msg})
        if exc.status_code == 405:
            return SortedJSONResponse(status_code=405, content={"erro": "Método HTTP não permitido."})
        return SortedJSONResponse(status_code=exc.status_code, content={"erro": str(exc.detail)})

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/receita-por-categoria")
    async def get_receita_por_categoria():
        return data["receita_list"]

    @app.get("/receita-por-categoria/{categoria}")
    async def get_receita_categoria(categoria: str):
        item = data["receita_map"].get(categoria)
        if item is None:
            raise HTTPException(status_code=404, detail=f"Categoria '{categoria}' não encontrada.")
        return item

    @app.get("/top-categorias")
    async def get_top_categorias():
        return data["top_categorias"]

    @app.get("/resumo")
    async def get_resumo():
        return data["resumo"]

    return app


def main():
    parser = argparse.ArgumentParser(description="Servidor HTTP para consulta dos resultados do pipeline.")
    parser.add_argument("--input", required=True, help="Diretório contendo os arquivos gerados pelo pipeline")
    parser.add_argument("--port", type=int, default=8000, help="Porta de escuta HTTP (padrão: 8000)")
    args = parser.parse_args()

    data = load_data(args.input)
    app = create_app(data)

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=args.port,
        log_level="warning",
    )


if __name__ == "__main__":
    main()