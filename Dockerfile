FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /srv

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY wsgi.py ./

RUN useradd --create-home --uid 10001 sorter \
    && mkdir -p /data/tmp \
    && chown -R sorter:sorter /data /srv
USER sorter

ENV SORTER_WORKDIR=/data/tmp \
    SORTER_QUOTA_BYTES=4096 \
    PORT=8000
EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD python -c "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:%s/healthz' % os.environ.get('PORT','8000'), timeout=2)"

# One worker only: the quota, the job registry and the pause gates live in
# process memory.  Threads let the two statements run and the UI poll at once.
CMD ["sh", "-c", "exec gunicorn --workers 1 --threads 8 --worker-class gthread --timeout 120 --worker-tmp-dir /data/tmp --no-control-socket --bind 0.0.0.0:${PORT} wsgi:app"]
