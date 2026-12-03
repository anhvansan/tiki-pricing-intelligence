FROM python:3.11.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN useradd --create-home --shell /bin/bash streamlit

WORKDIR /app

RUN pip install --no-cache-dir \
    streamlit==1.44.1 \
    altair==5.5.0 \
    pandas==2.2.3 \
    pyarrow==18.1.0 \
    pydantic==2.10.6 \
    pydantic-settings==2.7.1 \
    PyYAML==6.0.2 \
    google-cloud-bigquery==3.27.0 \
    db-dtypes==1.3.1

USER streamlit

EXPOSE 8501

HEALTHCHECK --interval=30s --timeout=5s --retries=3 --start-period=15s \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8501/_stcore/health', timeout=3)"

CMD ["streamlit", "run", "src/dashboard/app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true"]
