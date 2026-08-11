{{- define "kafkamenu.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "kafkamenu.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := include "kafkamenu.name" . -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "kafkamenu.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "kafkamenu.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kafkamenu.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "kafkamenu.labels" -}}
helm.sh/chart: {{ include "kafkamenu.chart" . }}
{{ include "kafkamenu.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: kafkamenu
{{- end -}}

{{- define "kafkamenu.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "kafkamenu.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "kafkamenu.applicationSecretName" -}}
{{- if .Values.secrets.application.create -}}
{{- printf "%s-secrets" (include "kafkamenu.fullname" .) -}}
{{- else -}}
{{- required "secrets.application.existingSecret is required when secret creation is disabled" .Values.secrets.application.existingSecret -}}
{{- end -}}
{{- end -}}

{{- define "kafkamenu.rootBootstrapSecretName" -}}
{{- if .Values.secrets.rootBootstrap.create -}}
{{- printf "%s-root-bootstrap" (include "kafkamenu.fullname" .) -}}
{{- else -}}
{{- required "secrets.rootBootstrap.existingSecret is required when secret creation is disabled" .Values.secrets.rootBootstrap.existingSecret -}}
{{- end -}}
{{- end -}}

{{- define "kafkamenu.persistenceClaimName" -}}
{{- default (printf "%s-managed-storage" (include "kafkamenu.fullname" .)) .Values.persistence.existingClaim -}}
{{- end -}}

{{- define "kafkamenu.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository .Values.image.tag -}}
{{- end -}}
{{- end -}}
