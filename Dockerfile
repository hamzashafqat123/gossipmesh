FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY gossipmesh ./gossipmesh
RUN pip install ".[demo]" \
    && useradd --create-home --uid 10001 mesh

USER mesh
EXPOSE 7946/udp 7946/tcp 8106

CMD ["gossipmesh", "demo", "--host", "0.0.0.0"]
