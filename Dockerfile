FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY recon ./recon
COPY data ./data
COPY output ./output
ENV DATA_DIR=/app/data DB_PATH=/app/state/recon.db
RUN mkdir -p /app/state
EXPOSE 8000
# one worker on purpose: SQLite + in-process cache. WEBHOOK_SECRET must be set at deploy time.
CMD ["sh", "-c", "uvicorn recon.app:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1"]
