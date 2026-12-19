# Sonuç analizi (analysis/compare.py). Tek bağımlılık matplotlib; sürümler ve sha256 hash'leri
# analysis/requirements.txt'te sabit. Kod imaja kopyalanmaz, compose ile salt okunur bağlanır.
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    # matplotlib yazı tipi önbelleği; root olmayan kullanıcının ev klasörü yok
    MPLCONFIGDIR=/tmp/matplotlib

COPY analysis/requirements.txt /tmp/requirements.txt

# Antivirüs kökü yalnızca derleme sırrı olarak verilir (yerel override), imaja yazılmaz.
RUN --mount=type=secret,id=extra_ca,required=false \
    set -e; \
    if [ -s /run/secrets/extra_ca ]; then \
      cat /etc/ssl/certs/ca-certificates.crt /run/secrets/extra_ca > /tmp/ca.pem; \
      export PIP_CERT=/tmp/ca.pem; \
    fi; \
    pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/requirements.txt; \
    rm -f /tmp/ca.pem /tmp/requirements.txt

RUN groupadd --gid 1000 appuser \
    && useradd --uid 1000 --gid 1000 --no-create-home --shell /usr/sbin/nologin appuser

WORKDIR /app
USER appuser

ENTRYPOINT ["python", "-I", "analysis/compare.py"]
