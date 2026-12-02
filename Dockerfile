FROM python:3.11.11-slim-bookworm

WORKDIR /opt/router
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ app/
COPY ui/ ui/
COPY model/predictor.py model/predictor.py
COPY model/artifacts/ model/artifacts/

RUN useradd --system --create-home router && install -d -o router -g router /var/log/router
USER router
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
