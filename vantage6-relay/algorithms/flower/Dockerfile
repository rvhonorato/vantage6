FROM ghcr.io/vantage6/infrastructure/algorithm-base:5.0

ENV PKG_NAME=v6_flower \
  FLWR_DISABLE_UPDATE_CHECK=1 \
  FLWR_TELEMETRY_ENABLED=0

COPY . /app
RUN pip install --no-cache-dir /app

CMD python -c "from vantage6.algorithm.tools.wrap import wrap_algorithm; wrap_algorithm()"
