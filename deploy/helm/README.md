# helm

Helm charts that **we write** (serving, and any chart with templates of our own). One folder per chart.

Third-party applications (MinIO, Traefik, ...) are not wrapped here: they are installed directly from the upstream chart
with the overrides in `../values/<app>/values.yaml`.
