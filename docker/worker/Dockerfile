# Local worker image for the Module 2.2 worker pools (development only).
# Build context: the repository root. Providers stay mock unless the
# environment passed to the container says otherwise.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /srv
ARG WITH_OBSERVABILITY=false
COPY requirements.txt requirements-observability.txt ./
RUN pip install --no-cache-dir -r requirements.txt \
    && if [ "$WITH_OBSERVABILITY" = "true" ]; then pip install --no-cache-dir -r requirements-observability.txt; fi

COPY app ./app

# Unprivileged user: workers need no root.
RUN useradd --create-home --uid 10001 worker
USER worker

ENTRYPOINT ["python", "-m", "app.temporal.worker"]
CMD ["--pools", "all"]
