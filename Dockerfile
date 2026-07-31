FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ /app/

ENV PORT=8088 \
    STATE_DIR=/config \
    SONARR_URL=http://10.0.1.3:8989 \
    QB_URL=http://10.0.1.3:1290

VOLUME /config
EXPOSE 8088

CMD ["python", "app.py"]
