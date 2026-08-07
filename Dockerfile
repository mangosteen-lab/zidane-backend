FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml README.md ./
COPY app ./app

RUN pip install --no-cache-dir . && \
    useradd --create-home --shell /usr/sbin/nologin zidane && \
    mkdir -p /var/lib/zidane/task_logs && chown -R zidane /var/lib/zidane

USER zidane
EXPOSE 17001
HEALTHCHECK --interval=30s --timeout=3s CMD python -c \
  "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:17001/healthz').status==200 else 1)"
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "17001"]
