FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && mkdir -p /data && chown 65534:65534 /data
COPY loadtest.py ./
USER 65534:65534
ENV PORT=8080 PYTHONUNBUFFERED=1 DATA_DIR=/data
EXPOSE 8080
CMD ["python", "loadtest.py"]
