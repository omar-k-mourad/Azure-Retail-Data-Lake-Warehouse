# Image for the Container Apps job that runs the pipeline in place on ADLS Gen2.
# Built with Docker Engine in WSL and pushed to ACR by azure/deploy_pipeline_job.ps1
# (the Azure for Students subscription refuses ACR Tasks, so `az acr build` is not available).
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
# Dependencies first, in their own layer: a code-only change then rebuilds and pushes a few KB.
COPY pyproject.toml ./
RUN mkdir -p src/retail_dwh && touch src/retail_dwh/__init__.py \
    && pip install ".[azure]" \
    && pip uninstall -y depi-retail-data-platform && rm -rf src
COPY src ./src
RUN pip install --no-deps . && useradd --create-home --uid 10001 pipeline
USER pipeline

# STORAGE_ACCOUNT is set on the job; FORCE_REPROCESS=true reprocesses an unchanged raw zone.
ENTRYPOINT ["retail-dwh", "run-lake"]
