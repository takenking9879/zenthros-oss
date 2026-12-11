{{- define "zenthros-agent.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "zenthros-agent.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- include "zenthros-agent.name" . | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "zenthros-agent.labels" -}}
app.kubernetes.io/name: {{ include "zenthros-agent.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/component: agent
{{- end -}}

{{- define "zenthros-agent.selectorLabels" -}}
app.kubernetes.io/component: agent
{{- end -}}

{{- define "zenthros-agent.enrollmentImage" -}}
{{- default .Values.agent.image .Values.enrollment.image -}}
{{- end -}}

{{- define "zenthros-agent.imagePullSecrets" -}}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
{{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{- /* The node log readers' namespace: one per release, as attached clusters
are releases of their own on one cluster. */ -}}
{{- define "zenthros-agent.nodeLogsNamespace" -}}
{{- .Values.logs.nodeReaderNamespace | default (printf "%s-node-logs" (include "zenthros-agent.fullname" .)) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- /* network: tailscale's Secrets: the two keys the hub gave, and the agent's
node state, which only the agent reads and writes. */ -}}
{{- define "zenthros-agent.tailscaleKeys" -}}
{{- printf "%s-tailscale-keys" (include "zenthros-agent.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "zenthros-agent.tailscaleState" -}}
{{- printf "%s-tailscale-state" (include "zenthros-agent.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "zenthros-agent.overTailnet" -}}
{{- if not (has .Values.network (list "direct" "tailscale")) -}}
{{- fail (printf "network: %q, want direct or tailscale" .Values.network) -}}
{{- end -}}
{{- if eq .Values.network "tailscale" }}true{{ end -}}
{{- end -}}
