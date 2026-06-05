FROM python:3.12-slim

WORKDIR /app

# System deps (LightGBM, psycopg2)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential libgomp1 libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Generate gRPC stubs from proto
RUN python -m grpc_tools.protoc \
    -I ../proto \
    --python_out=. \
    --grpc_python_out=. \
    ../proto/collector_data.proto

EXPOSE 8000

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

CMD ["python", "-m", "uvicorn", "api.server:app", "--host", "0.0.0.0", "--port", "8000"]
