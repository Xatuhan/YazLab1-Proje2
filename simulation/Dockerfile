FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY simulation/requirements.txt /tmp/requirements.txt

RUN --mount=type=secret,id=extra_ca,required=false \
    set -e; \
    if [ -s /run/secrets/extra_ca ]; then \
      cat /etc/ssl/certs/ca-certificates.crt /run/secrets/extra_ca > /tmp/ca.pem; \
      export PIP_CERT=/tmp/ca.pem; \
    fi; \
    pip install --no-cache-dir -r /tmp/requirements.txt; \
    rm -f /tmp/ca.pem /tmp/requirements.txt; \
    sumo --version

COPY config/ /app/config/
COPY simulation/ /app/simulation/

CMD ["python", "-u", "simulation/runner.py"]
