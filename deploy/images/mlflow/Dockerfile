# MLflow with sign-in through Keycloak (documents 06, 07 and 08): where the models and their versions are kept. What a version is allowed to do is not here but in
# Postgres, schema model_gov.
FROM python:3.12-slim
COPY requirements.txt /app/
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY apply_rights.py /app/
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin mlflow
USER 10001
# MLflow writes its own settings and temporary files below the home folder; the root file system is read only in the cluster
ENV HOME=/tmp PYTHONDONTWRITEBYTECODE=1 MLFLOW_DISABLE_AGENT_HINT=1 MLFLOW_DISABLE_TELEMETRY=true DO_NOT_TRACK=true
WORKDIR /tmp
EXPOSE 5000
CMD ["mlflow", "server", "--app-name", "oidc-auth", "--host", "0.0.0.0", "--port", "5000", "--workers", "1", "--serve-artifacts"]
