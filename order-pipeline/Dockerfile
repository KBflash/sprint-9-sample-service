FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt && useradd --system --uid 10001 app
COPY order_contract.py counter_delta.py dds_store.py cdm_service_store.py stg_enrichment.py stg_store.py stg_catalog.py service.py ./
USER 10001
EXPOSE 8080
CMD ["python", "-u", "service.py"]
