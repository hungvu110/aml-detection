# Build from the repo root: docker build -f serving/Dockerfile -t aml-serving .
FROM python:3.12-slim
WORKDIR /app
COPY serving/pyproject.toml ./
COPY serving/src ./src
RUN pip install --no-cache-dir .
USER 10001
EXPOSE 8000
CMD ["aml-serving"]
