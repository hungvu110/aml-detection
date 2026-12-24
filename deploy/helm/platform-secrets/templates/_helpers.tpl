{{/* Every Secret the chart makes: those of `secrets` and the targets of `copies`, as "namespace/name" keys. */}}
{{- define "platform-secrets.managed" -}}
{{- $all := dict -}}
{{- range .Values.secrets }}{{ $_ := set $all (printf "%s/%s" .namespace .name) true }}{{ end -}}
{{- range .Values.copies }}{{ $_ := set $all (printf "%s/%s" .to.namespace .to.secret) true }}{{ end -}}
{{- $all | toJson -}}
{{- end -}}

{{/* What the Job reads or writes, by namespace: the managed Secrets, the sources of the copies and of the templates. */}}
{{- define "platform-secrets.byNamespace" -}}
{{- $by := dict -}}
{{- range $key, $_ := include "platform-secrets.managed" . | fromJson }}
{{- $parts := splitList "/" $key }}{{ $ns := index $parts 0 }}
{{- $_ := set $by $ns (append (get $by $ns | default list) (index $parts 1)) }}
{{- end }}
{{- range .Values.copies }}
{{- $_ := set $by .from.namespace (append (get $by .from.namespace | default list) .from.secret) }}
{{- end }}
{{- $by | toJson -}}
{{- end -}}
