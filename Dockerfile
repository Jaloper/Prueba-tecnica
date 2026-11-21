# Bookworm ships Java 17, the newest JDK officially supported by Spark 3.5.
FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app/src

# Spark needs a JVM; procps provides `ps`, used by Spark's launcher scripts.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

# Run as an unprivileged user.
RUN useradd --create-home --uid 1000 app
WORKDIR /app

COPY requirements.txt requirements-dev.txt ./
RUN pip install -r requirements.txt -r requirements-dev.txt

USER app

# Download the Delta Lake JARs at build time so pipeline runs do not need internet access.
RUN python -c "from delta import configure_spark_with_delta_pip; \
from pyspark.sql import SparkSession; \
configure_spark_with_delta_pip(SparkSession.builder.master('local[1]')).getOrCreate().stop()"

COPY --chown=app:app src ./src
COPY --chown=app:app config ./config

CMD ["python", "-m", "metadata_framework.main"]
