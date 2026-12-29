FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 TZ=UTC
RUN pip install --no-cache-dir pytest==8.3.4 requests==2.32.3 "psycopg[binary]==3.2.3" pymysql==1.1.1 \
    && useradd -u 10002 -m grader
WORKDIR /tests
USER 10002:10002
CMD ["pytest", "-q", "/tests"]
