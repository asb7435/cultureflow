FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    HOME=/home/culturelink \
    PYTHONPATH=/app/src/rag

WORKDIR /app

RUN groupadd --gid 10001 culturelink \
    && useradd \
       --uid 10001 \
       --gid 10001 \
       --create-home \
       --shell /usr/sbin/nologin \
       culturelink

COPY docker/culturelink/requirements.txt \
     /tmp/culturelink-requirements.txt

RUN python -m pip install \
    --no-cache-dir \
    -r /tmp/culturelink-requirements.txt

COPY --chown=10001:10001 src/rag/ /app/src/rag/

COPY --chown=10001:10001 assets/ /app/assets/

ARG CULTURELINK_SHARE_ORIGIN=""
COPY docker/culturelink/share_preview.py /tmp/culturelink-share-preview.py
RUN if [ -n "$CULTURELINK_SHARE_ORIGIN" ]; then \
      python /tmp/culturelink-share-preview.py "$CULTURELINK_SHARE_ORIGIN"; \
    fi

COPY --chown=10001:10001 \
     docker/culturelink/config.toml \
     /app/.streamlit/config.toml

USER 10001:10001

EXPOSE 8501

HEALTHCHECK --interval=30s --timeout=5s \
    --start-period=30s --retries=3 \
    CMD ["python", "-c", "import urllib.request; r=urllib.request.urlopen('http://127.0.0.1:8501/_stcore/health', timeout=3); assert r.status == 200"]

ENTRYPOINT ["python", "-m", "streamlit", "run"]

CMD ["src/rag/streamlit_app.py"]
