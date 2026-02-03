FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app3_ML.py .

CMD ["python", "app3_ML.py"]
