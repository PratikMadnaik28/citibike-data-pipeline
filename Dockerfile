# One image with Python, Java and Spark, so the jobs run the same everywhere
FROM python:3.13-slim-trixie AS base
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt requirements-spark.txt ./
RUN pip install --no-cache-dir -r requirements-spark.txt
COPY src ./src
COPY sql ./sql

# Extra tools that are only needed for testing
FROM base AS test
RUN pip install --no-cache-dir pytest==9.1.1
COPY pytest.ini ./
COPY tests ./tests
CMD ["pytest", "-v"]

# The final image does not run as the root user
FROM base AS app
RUN useradd --create-home --uid 1001 pipeline
USER pipeline
CMD ["python", "src/daily_summary.py"]
