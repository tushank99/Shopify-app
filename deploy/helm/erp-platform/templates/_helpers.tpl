{{- define "erp.secretName" -}}
{{- if .Values.credentials.existingSecret -}}{{ .Values.credentials.existingSecret }}{{- else -}}erp-platform-credentials{{- end -}}
{{- end -}}

{{- define "erp.labels" -}}
app.kubernetes.io/part-of: erp-platform
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}
