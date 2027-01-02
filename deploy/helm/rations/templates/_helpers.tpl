{{/* Base name of every object: the release name, unless overridden. */}}
{{- define "rations.fullname" -}}
{{- default .Release.Name .Values.fullnameOverride | trunc 50 | trimSuffix "-" -}}
{{- end -}}

{{/* Name of the StatefulSet and headless Service of partition p: call with (list . p), here and below. p is
     a number, or the text that stands for one in the template for the controller. */}}
{{- define "rations.partitionName" -}}
{{- $root := index . 0 -}}
{{- printf "%s-p%v" (include "rations.fullname" $root) (index . 1) -}}
{{- end -}}

{{/* Labels shared by every object. */}}
{{- define "rations.labels" -}}
app.kubernetes.io/name: rations
{{ include "rations.releaseLabels" . }}
{{- end -}}

{{- define "rations.releaseLabels" -}}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | quote }}
{{- end -}}

{{/* Labels that select the pods of the whole cluster (the client Service). */}}
{{- define "rations.selectorLabels" -}}
app.kubernetes.io/name: rations
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* The accounts below may be numbers in YAML, so quote them. */}}
{{- define "rations.serviceAccountName" -}}
{{- $name := include "rations.text" .Values.serviceAccount.name -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "rations.fullname" .) $name -}}
{{- else -}}
{{- default "default" $name -}}
{{- end -}}
{{- end -}}

{{/* The pods of partition p, joined by ",". */}}
{{- define "rations.partitionPods" -}}
{{- $root := index . 0 -}}
{{- $sts := include "rations.partitionName" . -}}
{{- $pods := list -}}
{{- range $i := until (int $root.Values.replicas) -}}
{{- $pods = append $pods (printf "%s-%d.%s.%s.svc.%s:%d" $sts $i $sts $root.Release.Namespace $root.Values.clusterDomain (int $root.Values.port)) -}}
{{- end -}}
{{- join "," $pods -}}
{{- end -}}

{{/* The pods of every partition for the layout ConfigMap: partitions joined by ";". */}}
{{- define "rations.partitionPeers" -}}
{{- $root := . -}}
{{- $groups := list -}}
{{- range $p := until (int .Values.partitions) -}}
{{- $groups = append $groups (include "rations.partitionPods" (list $root $p)) -}}
{{- end -}}
{{- join ";" $groups -}}
{{- end -}}

{{/* The port for Prometheus; nothing if it is off: 0, empty, or not there, as after `--reuse-values` on a
     release of an older chart. */}}
{{- define "rations.scrapePort" -}}
{{- $text := include "rations.text" (default dict .Values.metrics).scrapePort -}}
{{- if not (has $text (list "" "0")) -}}
{{- if or (not (regexMatch "^[1-9][0-9]{0,4}$" $text)) (gt (int $text) 65535) -}}
{{- fail (printf "metrics.scrapePort must be a whole number from 1 to 65535 (0 turns it off), not %q" $text) -}}
{{- end -}}
{{- if eq (int $text) (int .Values.port) -}}
{{- fail (printf "metrics.scrapePort must not be the port of gRPC (port: %s)" $text) -}}
{{- end -}}
{{- $text -}}
{{- end -}}
{{- end -}}

{{/* Below: the controller of autoGrow, and the Job that removes what it added. */}}

{{/* The text that stands for the number of a partition; crates/rations-server/src/kube_partitions.rs has
     the same. */}}
{{- define "rations.partitionPlaceholder" -}}__PARTITION__{{- end -}}

{{/* Labels of an object of the controller: call with (list . component). The client Services do not
     select them. */}}
{{- define "rations.controllerLabels" -}}
{{ include "rations.controllerSelector" . }}
{{ include "rations.releaseLabels" (index . 0) | replace (printf "app.kubernetes.io/instance: %s\n" (index . 0).Release.Name) "" }}
{{- end -}}

{{- define "rations.controllerSelector" -}}
app.kubernetes.io/name: rations-controller
app.kubernetes.io/instance: {{ (index . 0).Release.Name }}
app.kubernetes.io/component: {{ index . 1 }}
{{- end -}}

{{/* A value as text: nothing if it is not set, and a whole number without an exponent. Helm reads the
     numbers of a file as float64, which would print 1000000 as 1e+06. */}}
{{- define "rations.text" -}}
{{- if and (kindIs "float64" .) (eq (toString (floor .)) (toString .)) -}}
{{- printf "%.0f" . -}}
{{- else if not (kindIs "invalid" .) -}}
{{- toString . -}}
{{- end -}}
{{- end -}}

{{/* A number of autoGrow: call with (list . name highest). Nothing if it is not set, as after
     `--reuse-values` on a release of an older chart. What the controller would refuse is refused here. */}}
{{- define "rations.growNumber" -}}
{{- $name := index . 1 -}}
{{- $highest := index . 2 -}}
{{- $text := include "rations.text" (get (default dict (index . 0).Values.autoGrow) $name) -}}
{{- if and $text (or (not (regexMatch "^[1-9][0-9]{0,17}$" $text)) (gt (int64 $text) (int64 $highest))) -}}
{{- fail (printf "autoGrow.%s must be a whole number from 1 to %d, not %q" $name (int64 $highest) $text) -}}
{{- end -}}
{{- $text -}}
{{- end -}}

{{/* The most partitions that autoGrow may make. */}}
{{- define "rations.maxPartitions" -}}
{{- $max := include "rations.text" .Values.autoGrow.maxPartitions -}}
{{- if or (not (regexMatch "^[1-9][0-9]{0,3}$" $max)) (gt (int $max) 5040) -}}
{{- fail (printf "autoGrow.enabled needs autoGrow.maxPartitions, a whole number from 1 to 5040, not %q: the most partitions there may be" $max) -}}
{{- end -}}
{{- $max -}}
{{- end -}}

{{/* The StatefulSet of the template for the controller. It is made by server-side apply, which refuses a
     variable that is there twice, as when extraEnv repeats one of the chart. As in a pod the last one
     counts, but for the two that others refer to. */}}
{{- define "rations.templateStatefulSet" -}}
{{- $set := include "rations.partitionStatefulSet" . | fromYaml -}}
{{- $container := index $set.spec.template.spec.containers 0 -}}
{{- $first := slice $container.env 0 2 -}}
{{- $seen := dict -}}
{{- range $first }}{{ $_ := set $seen .name true }}{{ end -}}
{{- $rest := list -}}
{{- range reverse (slice $container.env 2) -}}
{{- if not (hasKey $seen .name) }}{{ $rest = prepend $rest . }}{{ end -}}
{{- $_ := set $seen .name true -}}
{{- end -}}
{{- $_ := set $container "env" (concat $first $rest) -}}
{{- toJson $set -}}
{{- end -}}

{{/* The account of the controller. */}}
{{- define "rations.controllerAccount" -}}
{{- $name := include "rations.text" (default dict .Values.autoGrow).serviceAccountName -}}
{{- $data := include "rations.serviceAccountName" . -}}
{{- if and (not .Values.serviceAccount.create) (not $name) -}}
{{- fail "autoGrow.serviceAccountName must name an account that exists when serviceAccount.create is false, also after autoGrow was turned off if partitions were added: the uninstall removes them with it" -}}
{{- end -}}
{{- $name = default (printf "%s-controller" (include "rations.fullname" .)) $name -}}
{{- if eq $name $data -}}
{{- fail (printf "autoGrow.serviceAccountName must not be the account of the data pods (%s): they must get no right to create workloads" $data) -}}
{{- end -}}
{{- $name -}}
{{- end -}}

{{/* The account of the Job: one of its own, unless the user makes the accounts. */}}
{{- define "rations.removeAddedAccount" -}}
{{- $controller := include "rations.controllerAccount" . -}}
{{- if .Values.serviceAccount.create -}}
{{- printf "%s-remove-added" (include "rations.fullname" .) -}}
{{- else -}}
{{- $controller -}}
{{- end -}}
{{- end -}}

{{/* The pod of the controller or the Job: call with (list . account args). */}}
{{- define "rations.controllerPodSpec" -}}
{{- $root := index . 0 -}}
{{- $grow := default dict $root.Values.autoGrow -}}
serviceAccountName: {{ index . 1 | quote }}
securityContext:
  runAsNonRoot: true
  runAsUser: 65532
  runAsGroup: 65532
  seccompProfile:
    type: RuntimeDefault
{{- with $root.Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
containers:
  - name: controller
    image: "{{ $root.Values.image.repository }}:{{ default $root.Chart.AppVersion $root.Values.image.tag }}"
    imagePullPolicy: {{ $root.Values.image.pullPolicy }}
    command: ["/usr/local/bin/rations-controller"]
    args:
      {{- range index . 2 }}
      - {{ . | quote }}
      {{- end }}
    securityContext:
      allowPrivilegeEscalation: false
      readOnlyRootFilesystem: true
      capabilities:
        drop: ["ALL"]
    {{- with $grow.resources }}
    resources:
      {{- toYaml . | nindent 6 }}
    {{- end }}
{{- with $root.Values.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with $root.Values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* What the Job does: call with (list . labels account args). */}}
{{- define "rations.removeAddedSpec" -}}
backoffLimit: 3
# Helm waits for 5 minutes.
activeDeadlineSeconds: 240
# Helm deletes it at once when it is done. This is for one that failed, and for those of `kubectl apply`.
ttlSecondsAfterFinished: 86400
template:
  metadata:
    labels:
      {{- index . 1 | nindent 6 }}
  spec:
    restartPolicy: Never
    {{- include "rations.controllerPodSpec" (list (index . 0) (index . 2) (index . 3)) | nindent 4 }}
{{- end -}}

{{/* The names of the partitions from the first number to before the second, as a JSON list: call with
     (list . from to). */}}
{{- define "rations.partitionNames" -}}
{{- $root := index . 0 -}}
{{- $names := list -}}
{{- range $p := untilStep (int (index . 1)) (int (index . 2)) 1 -}}
{{- $names = append $names (include "rations.partitionName" (list $root $p)) -}}
{{- end -}}
{{- toJson $names -}}
{{- end -}}

{{/* The annotations of what `helm uninstall` runs last: call with the weight. */}}
{{- define "rations.uninstallHook" -}}
helm.sh/hook: post-delete
helm.sh/hook-weight: {{ . | quote }}
helm.sh/hook-delete-policy: before-hook-creation,hook-succeeded
{{- end -}}
