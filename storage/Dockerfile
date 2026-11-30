FROM python:3.12-slim

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    "connexion[uvicorn]>=3.0" \
    "connexion[swagger-ui]>=3.0" \
    sqlalchemy \
    pymysql \
    pyyaml \
    confluent-kafka

COPY . /app

EXPOSE 8090

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8090"]
