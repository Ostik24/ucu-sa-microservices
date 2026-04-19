FROM python:3.10-slim

WORKDIR /app

COPY config-server/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY config-server/app.py /app/app.py

ENV PYTHONUNBUFFERED=1

CMD ["python", "app.py"]
