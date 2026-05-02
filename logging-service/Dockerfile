FROM python:3.10-slim

WORKDIR /app

COPY logging-service/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY proto/__init__.py /app/proto/__init__.py
COPY proto/logging.proto /app/proto/logging.proto
COPY proto/consul_client.py /app/proto/consul_client.py
RUN python -m grpc_tools.protoc -I/app --python_out=/app --grpc_python_out=/app proto/logging.proto

COPY logging-service/app.py /app/app.py

ENV PYTHONUNBUFFERED=1

CMD ["python", "app.py"]
