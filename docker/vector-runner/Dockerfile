FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /opt/cultureflow

RUN pip install --no-cache-dir \
    requests==2.34.2 \
    trino==0.340.0

CMD ["python", "-u", "/opt/cultureflow/src/runner/vector_runner.py"]
