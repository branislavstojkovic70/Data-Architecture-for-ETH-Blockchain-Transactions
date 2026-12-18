FROM python:3.12-slim

RUN useradd --system --uid 10001 producer
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer.py .

USER producer
CMD ["python", "-u", "producer.py"]
