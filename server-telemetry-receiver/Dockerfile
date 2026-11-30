FROM python:3.12-slim

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    "connexion[uvicorn]>=3.0" \
    "connexion[swagger-ui]>=3.0" \
    aiokafka \
    pyyaml

COPY . /app

EXPOSE 8080

CMD ["uvicorn", "receiver:app", "--host", "0.0.0.0", "--port", "8080"]
