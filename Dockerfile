# Base oficial com Python 3.10 (Debian Bookworm slim para imagem enxuta)
FROM python:3.10-slim-bookworm

# Evita prompts interativos, geração de .pyc e buffer de logs no stdout/stderr
ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Instala Java JDK 17 (requisito do PySpark 3.5.1) e utilitários básicos
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        procps \
        bash && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Configura JAVA_HOME explicitamente para o JDK 17 no Debian Bookworm (amd64)
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="$JAVA_HOME/bin:$PATH"

# Define diretório de trabalho dentro do container
WORKDIR /app

# Copia requirements.txt primeiro para aproveitar o cache de camadas do Docker
COPY requirements.txt /app/requirements.txt

# Instala dependências do projeto + framework HTTP (FastAPI e Uvicorn)
RUN pip install --upgrade pip && \
    pip install -r /app/requirements.txt && \
    pip install "fastapi>=0.110.0" "uvicorn>=0.27.0"

# Copia o código-fonte, scripts e dados do projeto para o container
COPY . /app

# Garante permissão de execução no run.sh e remove eventuais quebras de linha CRLF (Windows)
RUN sed -i 's/\r$//' /app/run.sh && \
    chmod +x /app/run.sh

# Expõe a porta padrão da API
EXPOSE 8000

# Define o run.sh como entrypoint para permitir executar qualquer estágio diretamente
ENTRYPOINT ["/app/run.sh"]