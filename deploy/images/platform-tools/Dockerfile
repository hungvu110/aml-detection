# The image of the platform's own Jobs (deploy/helm/platform-secrets, and the Unity Catalog bootstrap): Python with the two
# libraries they need to make an RSA key and sign a JWT, installed here, at build time, so that a Job never downloads anything
# when it starts (a cluster that restarts offline must still run them). The scripts come from the charts, mounted read-only.
FROM python:3.12-alpine
RUN pip install --no-cache-dir "cryptography==51.0.1" "pyjwt==2.15.1"
USER 10001
ENTRYPOINT []
CMD ["python", "--version"]
