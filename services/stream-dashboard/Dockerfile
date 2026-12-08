FROM python:3.11-slim

# The app expects the repository layout: services/stream-dashboard/app.py and,
# mounted by Compose, data/reference/ (farm and block names) and optionally a
# local lakehouse under data/.
WORKDIR /opt/app
COPY requirements.txt services/stream-dashboard/requirements.txt
RUN pip install --no-cache-dir -r services/stream-dashboard/requirements.txt
COPY app.py services/stream-dashboard/app.py

EXPOSE 8501
CMD ["streamlit", "run", "services/stream-dashboard/app.py", \
     "--server.address=0.0.0.0", "--server.port=8501", \
     "--server.headless=true", "--browser.gatherUsageStats=false"]
