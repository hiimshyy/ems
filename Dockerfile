FROM python:3.10-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY examples ./examples
RUN python -m pip install --no-cache-dir ".[mqtt]"

RUN mkdir /data && groupadd --system emsai && useradd --system --gid emsai emsai \
    && chown emsai:emsai /data
USER emsai

ENTRYPOINT ["ems-ai"]
CMD ["--help"]
