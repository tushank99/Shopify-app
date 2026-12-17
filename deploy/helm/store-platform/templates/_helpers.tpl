{{- define "store.fullname" -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "store.labels" -}}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: store-platform
{{- end -}}

{{- define "store.configName" -}}
{{- printf "%s-config" (include "store.fullname" .) -}}
{{- end -}}

{{- define "store.secretName" -}}
{{- if .Values.credentials.existingSecret -}}
{{ .Values.credentials.existingSecret }}
{{- else -}}
{{- printf "%s-secret" (include "store.fullname" .) -}}
{{- end -}}
{{- end -}}
