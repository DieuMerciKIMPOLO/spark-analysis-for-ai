FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY entrypoints ./entrypoints
COPY workflows ./workflows
RUN pip install --no-cache-dir .
ENV PYTHONUNBUFFERED=1
RUN useradd --uid 1001 --create-home worker && chown -R 1001 /app
USER 1001
CMD ["python", "-m", "entrypoints.worker"]
