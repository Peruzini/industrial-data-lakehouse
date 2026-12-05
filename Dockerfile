FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements-dev.txt .
RUN pip install --no-cache-dir -r requirements-dev.txt
COPY pyproject.toml .
COPY contracts contracts
COPY src src
COPY tests tests
ENV SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON=python
CMD ["python", "-m", "pytest", "-m", "integration", "-q"]
