# tests/test_api.py
import csv
import json
import os
import sys
import pytest
from fastapi.testclient import TestClient

# Garante que a raiz do projeto esteja no sys.path para importar api.py
ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from api import create_app, load_data


@pytest.fixture
def sample_dir(tmp_path):
    """Cria um diretório isolado com os 4 arquivos esperados pelo estágio api."""
    # 1. revenue_by_category.csv (ordenado por category)
    with open(tmp_path / "revenue_by_category.csv", mode="w", encoding="utf-8", newline="\n") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["category", "revenue"])
        writer.writerow(["casa", "150.00"])
        writer.writerow(["eletronicos", "450.50"])
        writer.writerow(["livros", "80.00"])

    # 2. top_categories.csv
    with open(tmp_path / "top_categories.csv", mode="w", encoding="utf-8", newline="\n") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["category", "revenue", "rank"])
        writer.writerow(["eletronicos", "450.50", 1])
        writer.writerow(["casa", "150.00", 2])
        writer.writerow(["livros", "80.00", 3])

    # 3. dashboard_dataset.csv
    with open(tmp_path / "dashboard_dataset.csv", mode="w", encoding="utf-8", newline="\n") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["category", "revenue", "rank", "pct_share"])
        writer.writerow(["eletronicos", "450.50", 1, "66.20"])
        writer.writerow(["casa", "150.00", 2, "22.04"])
        writer.writerow(["livros", "80.00", 3, "11.76"])

    # 4. pipeline_summary.json (com as 7 chaves obrigatórias)
    summary = {
        "categorias_ranqueadas": ["eletronicos", "casa", "livros"],
        "event_counts": {"add_to_cart": 2, "purchase": 3, "view": 5},
        "ml_accuracy": 0.85,
        "products_por_categoria": {"casa": 2, "eletronicos": 3, "livros": 1},
        "sentiment_counts": {"neg": 1, "neu": 1, "pos": 3},
        "top_category": "eletronicos",
        "usuarios_com_receita": 3,
    }
    with open(tmp_path / "pipeline_summary.json", mode="w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2, sort_keys=True)

    return str(tmp_path)


@pytest.fixture
def client(sample_dir):
    """Instancia o TestClient do FastAPI sem precisar subir servidor real."""
    data = load_data(sample_dir)
    app = create_app(data)
    return TestClient(app)


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_receita_por_categoria_lista(client):
    response = client.get("/receita-por-categoria")
    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 3

    # Verifica ordenação alfabética por category e tipos exatos
    categories = [item["category"] for item in body]
    assert categories == sorted(categories)
    for item in body:
        assert isinstance(item["category"], str)
        assert isinstance(item["revenue"], str)
        assert "." in item["revenue"] and len(item["revenue"].split(".")[1]) == 2


def test_receita_por_categoria_existente(client):
    response = client.get("/receita-por-categoria/eletronicos")
    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, dict)
    assert body == {"category": "eletronicos", "revenue": "450.50"}
    assert isinstance(body["revenue"], str)


def test_receita_por_categoria_inexistente(client):
    response = client.get("/receita-por-categoria/categoria_que_nao_existe")
    assert response.status_code == 404
    body = response.json()
    assert "erro" in body
    assert isinstance(body["erro"], str)


def test_top_categorias(client):
    response = client.get("/top-categorias")
    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, list)
    assert len(body) == 3

    for item in body:
        assert isinstance(item["rank"], int)
        assert not isinstance(item["rank"], bool)
        assert isinstance(item["revenue"], str)
        assert isinstance(item["pct_share"], str)
        assert len(item["revenue"].split(".")[1]) == 2
        assert len(item["pct_share"].split(".")[1]) == 2


def test_resumo_7_chaves(client):
    response = client.get("/resumo")
    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, dict)

    chaves_obrigatorias = {
        "event_counts",
        "products_por_categoria",
        "usuarios_com_receita",
        "categorias_ranqueadas",
        "top_category",
        "ml_accuracy",
        "sentiment_counts",
    }
    assert chaves_obrigatorias.issubset(set(body.keys()))


def test_rota_inexistente_404(client):
    response = client.get("/endpoint-que-nao-existe")
    assert response.status_code == 404
    body = response.json()
    assert "erro" in body
    assert isinstance(body["erro"], str)


def test_metodo_nao_permitido_405(client):
    response = client.post("/health")
    assert response.status_code == 405
    body = response.json()
    assert "erro" in body
    assert isinstance(body["erro"], str)