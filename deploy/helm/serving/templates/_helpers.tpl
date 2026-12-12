{{- define "serving.labels" -}}
app.kubernetes.io/name: serving
app.kubernetes.io/part-of: aml
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}

{{- define "serving.selectorLabels" -}}
app.kubernetes.io/name: serving
{{- end }}
