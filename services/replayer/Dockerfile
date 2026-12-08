FROM python:3.11-slim

# Generator image for running inside the AWS VPC (EC2) where Amazon MSK is
# reachable. Locally the host Python environment works as well.
WORKDIR /opt/project
COPY requirements.txt services/replayer/requirements.txt
RUN pip install --no-cache-dir -r services/replayer/requirements.txt
COPY generator.py services/replayer/generator.py

ENTRYPOINT ["python", "services/replayer/generator.py"]
