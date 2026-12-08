# Build & push (from WSL, repo root):
#   docker build -t localhost:5000/gh-downloader:0.2 ingestion/
#   docker push localhost:5000/gh-downloader:0.2
FROM python:3.12.8-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY downloader.py .
USER 1000
ENTRYPOINT ["python", "-u", "/app/downloader.py"]
