FROM python:3.13-slim
WORKDIR /opt/water-monitoring
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY scripts ./scripts
EXPOSE 8000
CMD ["python", "scripts/run_api.py"]
