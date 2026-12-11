{{- define "sparks.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "sparks.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "sparks.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "sparks.labels" -}}
helm.sh/chart: {{ include "sparks.chart" . }}
{{ include "sparks.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "sparks.selectorLabels" -}}
app.kubernetes.io/name: {{ include "sparks.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: core
{{- end -}}

{{- define "sparks.asrLabels" -}}
helm.sh/chart: {{ include "sparks.chart" . }}
{{ include "sparks.asrSelectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "sparks.asrSelectorLabels" -}}
app.kubernetes.io/name: {{ include "sparks.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: asr
{{- end -}}

{{- define "sparks.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "sparks.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "sparks.coreImage" -}}
{{- if not .Values.core.image.tag -}}
{{- fail "core.image.tag is required (set an explicit release tag such as 0.1.4)" -}}
{{- end -}}
{{- printf "%s:%s" .Values.core.image.repository .Values.core.image.tag -}}
{{- end -}}

{{- define "sparks.asrImage" -}}
{{- if not .Values.asr.image.tag -}}
{{- fail "asr.image.tag is required when asr.enabled=true (set an explicit release tag such as 0.1.4)" -}}
{{- end -}}
{{- printf "%s:%s" .Values.asr.image.repository .Values.asr.image.tag -}}
{{- end -}}

{{- define "sparks.publicUrl" -}}
{{- if .Values.config.publicUrl -}}
{{- .Values.config.publicUrl -}}
{{- else if and .Values.httpRoute.enabled (gt (len .Values.httpRoute.hostnames) 0) -}}
{{- printf "https://%s" (index .Values.httpRoute.hostnames 0) -}}
{{- else if and .Values.ingress.enabled (gt (len .Values.ingress.hosts) 0) -}}
{{- printf "https://%s" (index .Values.ingress.hosts 0).host -}}
{{- else -}}
http://127.0.0.1:{{ .Values.service.port }}
{{- end -}}
{{- end -}}

{{- define "sparks.grpcTlsSecretName" -}}
{{- if eq .Values.grpcTls.mode "certManager" -}}
{{- default (printf "%s-grpc-tls" (include "sparks.fullname" .)) .Values.grpcTls.secretName -}}
{{- else if eq .Values.grpcTls.mode "secret" -}}
{{- .Values.grpcTls.secretName -}}
{{- end -}}
{{- end -}}

{{- define "sparks.validate" -}}
{{- if not .Values.database.existingSecret -}}
{{- fail "database.existingSecret is required (e.g. your CloudNativePG <cluster>-app Secret)" -}}
{{- end -}}
{{- if not .Values.persistence.enabled -}}
{{- fail "persistence.enabled must be true so /data/blobs survives pod restarts" -}}
{{- end -}}
{{- $hasMcpToken := and .Values.auth.existingSecret .Values.auth.mcpTokenKey -}}
{{- if and (not $hasMcpToken) (not .Values.auth.allowUnauthenticatedMcp) -}}
{{- fail "set auth.existingSecret (with mcpTokenKey) or explicitly set auth.allowUnauthenticatedMcp=true for a trusted private network" -}}
{{- end -}}
{{- $hasNodeToken := and .Values.auth.existingSecret .Values.auth.nodeTokenKey -}}
{{- if and (not $hasNodeToken) (not .Values.auth.allowUnauthenticatedNodes) -}}
{{- fail "set auth.existingSecret (with nodeTokenKey) or explicitly set auth.allowUnauthenticatedNodes=true for a trusted private network" -}}
{{- end -}}
{{- $tlsMode := .Values.grpcTls.mode | default "none" -}}
{{- if not (has $tlsMode (list "none" "secret" "certManager")) -}}
{{- fail (printf "grpcTls.mode must be one of none, secret, or certManager (got %q)" $tlsMode) -}}
{{- end -}}
{{- if and (eq $tlsMode "secret") (not .Values.grpcTls.secretName) -}}
{{- fail "grpcTls.secretName is required when grpcTls.mode=secret" -}}
{{- end -}}
{{- if eq $tlsMode "certManager" -}}
{{- if not .Values.grpcTls.certManager.issuerRef.name -}}
{{- fail "grpcTls.certManager.issuerRef.name is required when grpcTls.mode=certManager" -}}
{{- end -}}
{{- if eq (len .Values.grpcTls.certManager.dnsNames) 0 -}}
{{- fail "grpcTls.certManager.dnsNames must contain at least one hostname when grpcTls.mode=certManager" -}}
{{- end -}}
{{- end -}}
{{- end -}}
