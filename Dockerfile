# TydeWorker for linux/amd64. The same image runs every worker: identity,
# credentials and limits come from the environment, state lives in /data.
FROM python:3.12.16-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl ffmpeg handbrake-cli tini \
    && rm -rf /var/lib/apt/lists/* \
    && ffmpeg -hide_banner -version && ffprobe -hide_banner -version && HandBrakeCLI --version

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir --disable-pip-version-check -r requirements.txt && pip check

# Name every file. Nothing else in the build folder can reach the image.
COPY app/filename.py app/link_parser.py app/locking.py app/media_probe.py app/media_processing.py \
     app/media_tools.py app/mp4_layout.py app/processing_profiles.py app/remote_url.py ./app/
COPY app/localtyde ./app/localtyde

# A new named volume copies the ownership of this folder.
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin tydeworker \
    && install -d -o tydeworker -g tydeworker -m 0750 /data \
    && python -m compileall -q app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOME=/tmp \
    LOCALTYDE_ENV_FILE= \
    LOCALTYDE_DATA_ROOT=/data \
    LOCALTYDE_DASHBOARD_HOST=0.0.0.0 \
    LOCALTYDE_DASHBOARD_PORT=8766
USER 10001:10001
EXPOSE 8766

# Liveness only. A coordinator outage must not restart the container.
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${LOCALTYDE_DASHBOARD_PORT}/health" || exit 1

ENTRYPOINT ["tini", "--"]
CMD ["python", "-m", "app.localtyde.cli", "run"]
