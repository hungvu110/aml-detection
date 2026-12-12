# helm

Helm charts that **we write**. One folder per chart; `serving` (the Case API: Deployment, Service, Ingress) and `spark-history` (the Spark History Server: one Deployment; see `deploy/values/spark-history/README.md`).

- Defaults are in `<chart>/values.yaml`; the values of the deployed environment are in `deploy/values/<chart>/values.yaml`, which also holds the
  image tag that CI rewrites (`.github/workflows/serving-image.yml`).
- Argo CD renders the chart straight from this folder (`deploy/argocd/apps/serving.yaml`).
- Check a chart locally: `helm lint deploy/helm/serving -f deploy/values/serving/values.yaml`, or run `deploy/scripts/validate.py`.

Third-party applications (MinIO, Traefik, Argo CD) are not wrapped here: they are installed from the upstream chart with the overrides in
`../values/<app>/values.yaml`.
