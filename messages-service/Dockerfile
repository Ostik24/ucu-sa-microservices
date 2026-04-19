FROM python:3.10-slim

WORKDIR /app

COPY messages-service/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY messages-service/app.py /app/app.py

ENV PYTHONUNBUFFERED=1

CMD ["python", "app.py"]
