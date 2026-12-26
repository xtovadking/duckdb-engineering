# EDAP Linux/amd64 serving lab. Resolve and approve the image digest for release.
FROM python:3.12.16-slim-bookworm
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 HOME=/tmp
COPY requirements-api.lock ./
RUN python -m pip install --no-cache-dir -r requirements-api.lock \
    && python -m pip check
COPY api/__init__.py api/main.py api/auth.py api/telemetry.py ./api/
COPY scripts/analytics_validation.py scripts/bootstrap.py scripts/full_release.py scripts/governed_release.py scripts/publish_files.py scripts/secure_analytics.py scripts/telemetry.py scripts/validate_dbt.py scripts/validate_fixture.py ./scripts/
COPY config/policy.json ./config/
COPY fixtures/contracts/retail_v1.json ./fixtures/contracts/
COPY fixtures/reference/ch02_kpis_seed42_100k.json ./fixtures/reference/
RUN python -c 'import api.main'
USER 10001:10001
EXPOSE 8000
CMD ["python","-m","uvicorn","api.main:app_factory","--factory","--host","0.0.0.0","--port","8000","--workers","1","--no-access-log"]
