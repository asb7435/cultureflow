FROM python:3.12-slim

WORKDIR /opt/cultureflow

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

COPY requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir \
    -r /tmp/requirements.txt

CMD ["python", "-u", "/opt/cultureflow/src/runner/ingestion_runner.py"]
