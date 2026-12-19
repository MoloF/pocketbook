{{/* The labels every object of the release carries, and its pods are selected by. */}}
{{- define "service.labels" -}}
app.kubernetes.io/name: {{ .Release.Name }}
{{- end -}}
