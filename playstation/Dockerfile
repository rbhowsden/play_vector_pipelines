FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ps_http.py ps_store.py concept_log.py .
CMD ["python", "concept_log.py"]
