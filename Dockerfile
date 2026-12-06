FROM python:3.12-slim
WORKDIR /app
COPY app.py ui_api.py ./
COPY ui/index.html ui/index.html
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/* && pip install --no-cache-dir cryptography==44.0.0 faster-whisper==1.2.1 && python app.py selfcheck && rm -rf data && mkdir /data && chown 1000 /data
USER 1000
ENV DATA_DIR=/data PYTHONUNBUFFERED=1
HEALTHCHECK --interval=30s --timeout=5s CMD python -c "import urllib.request;urllib.request.urlopen('http://localhost:8000/health?live',timeout=4)"
CMD ["python", "app.py"]
