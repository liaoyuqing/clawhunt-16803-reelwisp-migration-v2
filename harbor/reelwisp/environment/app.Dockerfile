FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 TZ=UTC
RUN pip install --no-cache-dir fastapi==0.115.6 uvicorn==0.34.0 "psycopg[binary]==3.2.3" pymysql==1.1.1 confluent-kafka==2.6.1 \
    && useradd -u 10001 -m app
WORKDIR /srv
COPY app /srv/app
USER 10001:10001
EXPOSE 8001 8002 8003
CMD ["uvicorn", "app.clipd:app", "--host", "0.0.0.0", "--port", "8001"]
