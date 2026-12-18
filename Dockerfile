FROM python:3.13-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends osmium-tool ca-certificates tini \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml ./
COPY osmupdater ./osmupdater
RUN pip install --no-cache-dir .

RUN useradd --system --uid 10001 --home /data osm && mkdir -p /data && chown osm /data
USER osm
ENV DATA_DIR=/data PYTHONUNBUFFERED=1
VOLUME ["/data"]
EXPOSE 8000

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["osm-updater", "loop"]
