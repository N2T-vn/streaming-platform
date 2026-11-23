FROM python:3.12-slim

WORKDIR /app
COPY services/backend/app.py services/backend/schema.sql services/backend/
COPY services/dashboard/public/ services/dashboard/public/

RUN mkdir /data && chown 10001:10001 /data
USER 10001:10001
ENV DASHBOARD_HOST=0.0.0.0 DASHBOARD_PORT=8000 DASHBOARD_DB_PATH=/data/dashboard.sqlite3
VOLUME ["/data"]
EXPOSE 8000
HEALTHCHECK CMD ["python", "-c", "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:' + os.environ['DASHBOARD_PORT'] + '/api/health', timeout=3).close()"]

CMD ["python", "services/backend/app.py"]
