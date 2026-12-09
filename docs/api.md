# Documentação da API REST — MercadoFacil

A API REST do projeto **MercadoFacil** expõe os indicadores analíticos consolidados pelo pipeline Big Data (`receita_by_category.csv`, `top_categories.csv` e `pipeline_summary.json`) para consumo por aplicações cliente, dashboards e integrações externas. A arquitetura ponta a ponta, incluindo a camada de exposição via API, está ilustrada em `docs/img/arquitetura.png`.

---

## 1. Contrato dos Endpoints

A aplicação é construída com **FastAPI** e utiliza uma classe de resposta customizada (`SortedJSONResponse`), garantindo respostas no formato `application/json` (codificação UTF-8) com chaves ordenadas alfabeticamente e formatação determinística.

| Método | Caminho | Descrição | Código HTTP | Formato de Resposta |
| :---: | :--- | :--- | :---: | :--- |
| `GET` | `/health` | Verifica a disponibilidade e a saúde do serviço HTTP. | `200 OK` | Objeto JSON (`{"status": "ok"}`) |
| `GET` | `/receita-por-categoria` | Retorna a receita realizada agrupada por todas as categorias de produtos. | `200 OK` | Lista de objetos JSON (`category` string, `revenue` string `"0.00"`) |
| `GET` | `/receita-por-categoria/{categoria}` | Retorna a receita realizada de uma categoria específica informada no caminho. | `200 OK` / `404` | Objeto JSON (`category`, `revenue` string `"0.00"`) ou `{"erro": "..."}` |
| `GET` | `/top-categorias` | Retorna o ranking das categorias ordenadas por receita e participação percentual (`pct_share`). | `200 OK` | Lista de objetos JSON (`rank` int, `category` string, `revenue` string `"0.00"`, `pct_share` string `"0.00"`) |
| `GET` | `/resumo` | Retorna o conteúdo completo de `pipeline_summary.json` gerado pelo pipeline integrado. | `200 OK` | Objeto JSON com as 7 chaves consolidadas do pipeline |

---

## 2. Tratamento de Erros (`404` e `405`)

Os *exception handlers* da aplicação retornam respostas via `SortedJSONResponse` utilizando a chave padronizada **`"erro"`**:

### `404 Not Found` — Rota ou Categoria Inexistente
Ocorre quando o cliente requisita uma rota não mapeada (ex.: `GET /rota-inexistente`) ou consulta uma categoria ausente em `/receita-por-categoria/{categoria}`:

```json
{
  "erro": "Recurso não encontrado"
}
```

### `405 Method Not Allowed` — Método HTTP Não Permitido
Ocorre quando o cliente envia um verbo HTTP diferente de `GET` (como `POST`, `PUT` ou `DELETE`) para um endpoint somente leitura (ex.: `POST /top-categorias`):

```json
{
  "erro": "Método não permitido"
}
```

---

## 3. Como Subir a API

### 3.1. Execução Local via `run.sh`
A partir da raiz do projeto, apontando `--input` para o diretório onde o pipeline gravou os arquivos de saída (ex.: `./saida_amostra` ou `./saida_escala`):

```bash
./run.sh api --input <diretório> [--port 8000]
```

Exemplo concreto:
```bash
./run.sh api --input ./saida_amostra --port 8000
```

### 3.2. Execução via Container Docker
Construindo a imagem do projeto, montando o diretório de saída gerado e iniciando a API pela porta `8000`:

```bash
docker build -t mercadofacil-bigdata .
docker run --rm -p 8000:8000 -v "$(pwd)/saida_amostra:/app/saida_amostra" mercadofacil-bigdata ./run.sh api --input /app/saida_amostra --port 8000
```

A documentação interativa OpenAPI (Swagger UI) fica disponível em `http://localhost:8000/docs`.

---

## 4. Como Chamar (Exemplos de Requisição e Resposta)

### 4.1. `GET /health`
**Requisição:**
```bash
curl -i -X GET http://localhost:8000/health
```

**Resposta (`200 OK`):**
```json
{
  "status": "ok"
}
```

### 4.2. `GET /receita-por-categoria`
**Requisição:**
```bash
curl -i -X GET http://localhost:8000/receita-por-categoria
```

**Resposta (`200 OK` — valores reais da amostra):**
```json
[
  {
    "category": "eletronicos",
    "revenue": "679.58"
  },
  {
    "category": "livros",
    "revenue": "885.52"
  },
  {
    "category": "moda",
    "revenue": "251.16"
  }
]
```

### 4.3. `GET /receita-por-categoria/{categoria}`
**Requisição:**
```bash
curl -i -X GET http://localhost:8000/receita-por-categoria/livros
```

**Resposta (`200 OK`):**
```json
{
  "category": "livros",
  "revenue": "885.52"
}
```

### 4.4. `GET /top-categorias`
**Requisição:**
```bash
curl -i -X GET http://localhost:8000/top-categorias
```

**Resposta (`200 OK` — valores reais da amostra):**
```json
[
  {
    "category": "livros",
    "pct_share": "48.76",
    "rank": 1,
    "revenue": "885.52"
  },
  {
    "category": "eletronicos",
    "pct_share": "37.42",
    "rank": 2,
    "revenue": "679.58"
  },
  {
    "category": "moda",
    "pct_share": "13.83",
    "rank": 3,
    "revenue": "251.16"
  }
]
```

### 4.5. `GET /resumo`
**Requisição:**
```bash
curl -i -X GET http://localhost:8000/resumo
```

**Resposta (`200 OK` — conteúdo real de `pipeline_summary.json` na amostra):**
```json
{
  "categorias_ranqueadas": 3,
  "event_counts": {
    "add_to_cart": 14,
    "purchase": 6,
    "view": 40
  },
  "ml_accuracy": 0.8889,
  "products_por_categoria": {
    "casa": 1,
    "eletronicos": 3,
    "esporte": 1,
    "livros": 3,
    "moda": 2
  },
  "sentiment_counts": {
    "neg": 10,
    "neu": 3,
    "pos": 2
  },
  "top_category": "livros",
  "usuarios_com_receita": 6
}
```

### 4.6. Exemplos de Chamadas de Erro (`404` e `405`)

**Teste `404 Not Found` (categoria inexistente):**
```bash
curl -i -X GET http://localhost:8000/receita-por-categoria/categoria_inexistente
# HTTP/1.1 404 Not Found
# {"erro":"Recurso não encontrado"}
```

**Teste `405 Method Not Allowed` (método `POST` em endpoint `GET`):**
```bash
curl -i -X POST http://localhost:8000/top-categorias
# HTTP/1.1 405 Method Not Allowed
# {"erro":"Método não permitido"}
```