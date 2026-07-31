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

# /healthz makes no upstream calls, so a Sonarr outage won't restart us — but a dead
# worker thread (the one that actually sweeps) will.
HEALTHCHECK --interval=60s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import urllib.request,os,sys; \
sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('PORT','8088')+'/healthz', timeout=4).status==200 else 1)"

CMD ["python", "app.py"]
