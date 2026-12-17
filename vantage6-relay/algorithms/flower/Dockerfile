FROM ghcr.io/vantage6/infrastructure/algorithm-base:5.0

ENV PKG_NAME=v6_flower

COPY . /app
RUN pip install /app

CMD python -c "from vantage6.algorithm.tools.wrap import wrap_algorithm; wrap_algorithm()"
