FROM python:3.13-slim
WORKDIR /opt/water-monitoring
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY scripts ./scripts
COPY alembic.ini ./alembic.ini
COPY migrations ./migrations
RUN addgroup --system watermonitor \
    && adduser --system --ingroup watermonitor --home /home/watermonitor watermonitor \
    && mkdir -p /var/lib/water-monitoring \
    && chown -R watermonitor:watermonitor /home/watermonitor /var/lib/water-monitoring
ENV HOME=/home/watermonitor \
    XDG_DATA_HOME=/var/lib/water-monitoring \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
USER watermonitor
EXPOSE 10000
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-10000}"]
