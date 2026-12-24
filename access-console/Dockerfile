# Build from the repo root: docker build -f access-console/Dockerfile -t aml-access-console .
FROM python:3.12-slim
WORKDIR /app
COPY access-console/pyproject.toml ./
COPY access-console/src ./src
RUN pip install --no-cache-dir .
USER 10001
EXPOSE 8080
CMD ["aml-access-console", "serve"]
