FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY pyproject.toml run_catalog_sync.py run_details_sync.py run_daily_pipeline.py ./
COPY src/ ./src/

RUN useradd --create-home --shell /bin/bash appuser
USER appuser

ENTRYPOINT ["python", "run_daily_pipeline.py"]
CMD ["--discovery-mode", "full", "--details-limit", "2000"]
