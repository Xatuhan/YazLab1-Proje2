# Spark imajı + pandas/pyarrow (pencere göstergelerinin durum API'si için).
# docker compose up ilk açılışta bu imajı kendiliğinden derler.
FROM apache/spark:4.3.0-scala2.13-java17-python3-ubuntu

USER root
COPY requirements.txt /tmp/requirements.txt

# extra_ca: isteğe bağlı derleme sırrı. HTTPS trafiğini araya girerek inceleyen bir antivirüs varsa
# onun kök sertifikası verilir (README > Sık karşılaşılan sorunlar). Verilmezse yalnızca sistem
# sertifikaları kullanılır. Sır imaja yazılmaz; TLS doğrulaması kapatılmaz.
RUN --mount=type=secret,id=extra_ca,required=false \
    set -e; \
    if [ -s /run/secrets/extra_ca ]; then \
      cat /etc/ssl/certs/ca-certificates.crt /run/secrets/extra_ca > /tmp/ca.pem; \
      export PIP_CERT=/tmp/ca.pem; \
    fi; \
    pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/requirements.txt; \
    rm -f /tmp/ca.pem /tmp/requirements.txt

# Checkpoint volume'unun bağlanacağı klasör; boş volume sahipliği buradan alır (spark yazabilsin)
RUN mkdir -p /opt/spark/checkpoint && chown spark:spark /opt/spark/checkpoint

USER spark
