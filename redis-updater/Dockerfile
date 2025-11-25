FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY redis_updater.py .

CMD ["python", "redis_updater.py"]

