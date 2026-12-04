# Single-container: FastAPI API + APScheduler nightly ingest into SQL Server (IMDB database)
# Debian 12 (bookworm): Microsoft's msodbcsql18 / mssql-tools18 packages target it.

FROM python:3.12-slim-bookworm

WORKDIR /app

# ODBC Driver 18 (pyodbc) + mssql-tools18 (bcp, used for bulk loading)
RUN apt-get update && apt-get install -y --no-install-recommends curl gnupg2 ca-certificates \
    && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
    && echo "deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" \
       > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 mssql-tools18 unixodbc \
    && apt-get purge -y gnupg2 && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/*

# Non-root user (UID/GID 1000); host volumes should be writable by this user
RUN groupadd -r app --gid=1000 && useradd -r -g app --uid=1000 app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

# Entrypoint creates required dirs under mounted volumes
RUN chmod +x /app/docker/entrypoint.sh 2>/dev/null || true

ENV PYTHONUNBUFFERED=1 \
    LANG=C.UTF-8 \
    PATH="$PATH:/opt/mssql-tools18/bin"
ENV DATA_DIR=/app/data
ENV LOG_DIR=/app/logs

# Default env (override in Compose)
ENV DOWNLOAD_DIR=/app/data/downloads
ENV TMP_DIR=/app/data/tmp
ENV META_DIR=/app/data
ENV BCP_PATH=/opt/mssql-tools18/bin/bcp

EXPOSE 11100

USER app
ENTRYPOINT ["/app/docker/entrypoint.sh"]
CMD ["uvicorn", "imdb_service.api:app", "--host", "0.0.0.0", "--port", "11100", "--workers", "4"]
