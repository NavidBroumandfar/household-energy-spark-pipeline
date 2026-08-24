FROM python:3.12.13-slim-bookworm AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir --requirement requirements.txt \
    && addgroup --system --gid 10001 pipeline \
    && adduser --system --uid 10001 --gid 10001 --home /nonexistent --no-create-home pipeline

COPY --chown=10001:10001 src ./src

USER 10001:10001

FROM runtime AS test

USER root
COPY requirements-dev.txt ./
RUN python -m pip install --no-cache-dir --requirement requirements-dev.txt
COPY --chown=10001:10001 tests ./tests
USER 10001:10001

FROM runtime AS final

CMD ["python", "-m", "energy_pipeline.verify"]
