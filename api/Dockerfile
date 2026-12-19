FROM python:3.12.10-slim-bookworm
WORKDIR /app
COPY api/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY common /app/common
COPY schemas /app/schemas
COPY storefront /app/storefront
COPY api/app /app/api/app
COPY simulator /app/simulator
COPY reconciliation /app/reconciliation
COPY tests /app/tests
COPY requirements.txt /app/requirements.txt
COPY api/requirements.txt /app/api/requirements.txt
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
CMD ["uvicorn", "api.app.main:app", "--host", "0.0.0.0", "--port", "8000"]
