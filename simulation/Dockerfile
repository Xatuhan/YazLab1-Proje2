FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       libatomic1 \
       libexpat1 \
       libgl1 \
       libx11-6 \
       libxext6 \
       libxrender1 \
    && rm -rf /var/lib/apt/lists/*

COPY simulation/requirements.txt /tmp/requirements.txt

RUN --mount=type=secret,id=extra_ca,required=false \
    set -e; \
    if [ -s /run/secrets/extra_ca ]; then \
      cat /etc/ssl/certs/ca-certificates.crt /run/secrets/extra_ca > /tmp/ca.pem; \
      export PIP_CERT=/tmp/ca.pem; \
    fi; \
    pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/requirements.txt; \
    rm -f /tmp/ca.pem /tmp/requirements.txt; \
    sumo --version

RUN groupadd --gid 1000 appuser \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/sh appuser \
    && mkdir -p /app/results \
    && chown -R appuser:appuser /app

COPY --chown=appuser:appuser config/ /app/config/
COPY --chown=appuser:appuser simulation/ /app/simulation/

USER appuser

CMD ["python", "-u", "simulation/runner.py"]
