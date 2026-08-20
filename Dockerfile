FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PATH=/app/.venv/bin:$PATH
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN pip install --no-cache-dir uv==0.9.3 \
    && uv sync --frozen --no-dev --no-install-project
COPY app ./app
RUN uv sync --frozen --no-dev \
    && useradd --system --create-home --home-dir /var/lib/zidane zidane \
    && mkdir -p /var/lib/zidane && chown -R zidane:zidane /var/lib/zidane
USER zidane
VOLUME ["/var/lib/zidane"]
EXPOSE 17001
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:17001/readyz', timeout=2)"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "17001"]
