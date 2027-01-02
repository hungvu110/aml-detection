{{- define "mlflow.authDatabase" -}}
- name: AUTH_DB_PASSWORD
  valueFrom: { secretKeyRef: { name: {{ .Values.postgres.secretName }}, key: mlflow_auth } }
- { name: OIDC_USERS_DB_URI, value: "postgresql+psycopg2://mlflow_auth:$(AUTH_DB_PASSWORD)@{{ .Values.postgres.host }}/mlflow_auth" }
{{- end -}}
