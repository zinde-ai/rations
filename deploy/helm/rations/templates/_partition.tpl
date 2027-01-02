{{/* The controller writes here which template it made the object from, and changes the object when that is
     not the one of now. Empty, so that it brings a partition up to date that Helm took and gave back. */}}
{{- define "rations.noTemplate" -}}
rations.io/template-hash: ""
{{- end -}}

{{/* The headless Service of partition p, (list . p): stable pod names for replication and routing.
     Not-ready pods are published too: a restoring master must be reachable by its replicas. */}}
{{- define "rations.partitionService" -}}
{{- $root := index . 0 -}}
{{- $p := index . 1 -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ include "rations.partitionName" (list $root $p) }}
  namespace: {{ $root.Release.Namespace }}
  labels:
    {{- include "rations.labels" $root | nindent 4 }}
    rations.io/partition: {{ $p | quote }}
  annotations:
    {{- include "rations.noTemplate" $ | nindent 4 }}
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
    {{- include "rations.selectorLabels" $root | nindent 4 }}
    rations.io/partition: {{ $p | quote }}
  ports:
    - name: grpc
      port: {{ int $root.Values.port }}
      targetPort: grpc
{{- end -}}

{{/* The StatefulSet of partition p, (list . p layout): R pods, one master and R - 1 replicas, which read
     the ConfigMap `layout`. */}}
{{- define "rations.partitionStatefulSet" -}}
{{- $root := index . 0 -}}
{{- $p := index . 1 -}}
{{- $layout := index . 2 -}}
{{- $name := include "rations.partitionName" (list $root $p) -}}
{{- $scrapePort := include "rations.scrapePort" $root -}}
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: {{ $name }}
  namespace: {{ $root.Release.Namespace }}
  labels:
    {{- include "rations.labels" $root | nindent 4 }}
    rations.io/partition: {{ $p | quote }}
  annotations:
    {{- include "rations.noTemplate" $ | nindent 4 }}
    {{- if $root.Values.s3.bucket }}
    # T066: the S3 sink is deprecated; see docs/OPERATIONS.md.
    rations.io/deprecated: "The S3 sink (s3.* values) is deprecated and will be removed; use replicas and local snapshots"
    {{- end }}
spec:
  serviceName: {{ $name }}
  replicas: {{ int $root.Values.replicas }}
  # Pods do not wait for each other, so a cold start (a restore from S3, or every pod coming
  # back from its own volume) is not serialised behind readiness.
  podManagementPolicy: Parallel
  selector:
    matchLabels:
      {{- include "rations.selectorLabels" $root | nindent 6 }}
      rations.io/partition: {{ $p | quote }}
  template:
    metadata:
      labels:
        {{- include "rations.labels" $root | nindent 8 }}
        rations.io/partition: {{ $p | quote }}
        {{- with $root.Values.podLabels }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      {{- with $root.Values.podAnnotations }}
      annotations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
    spec:
      serviceAccountName: {{ include "rations.serviceAccountName" $root | quote }}
      terminationGracePeriodSeconds: {{ int $root.Values.terminationGracePeriodSeconds }}
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        {{- if $root.Values.persistence.enabled }}
        # The volume is writable for the server's group.
        fsGroup: 65532
        {{- end }}
        seccompProfile:
          type: RuntimeDefault
      {{- with $root.Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
        - name: rations
          image: "{{ $root.Values.image.repository }}:{{ default $root.Chart.AppVersion $root.Values.image.tag }}"
          imagePullPolicy: {{ $root.Values.image.pullPolicy }}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          ports:
            - name: grpc
              containerPort: {{ int $root.Values.port }}
            {{- with $scrapePort }}
            - name: metrics
              containerPort: {{ . }}
            {{- end }}
          env:
            # The next two are used by the $(...) references below, so they come first.
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
            - name: RATIONS_LISTEN
              value: {{ printf "0.0.0.0:%d" (int $root.Values.port) | quote }}
            - name: RATIONS_NODE_NAME
              value: $(POD_NAME)
            # The pod's stable DNS name under the partition's headless Service; replicas
            # follow the master at this address.
            - name: RATIONS_ADVERTISE_ADDR
              value: {{ printf "$(POD_NAME).%s.$(POD_NAMESPACE).svc.%s:%d" $name $root.Values.clusterDomain (int $root.Values.port) | quote }}
            - name: RATIONS_ELECTION
              value: kubernetes
            - name: RATIONS_LEASE_NAME
              value: {{ printf "%s-leader" $name | quote }}
            - name: RATIONS_LEASE_NAMESPACE
              value: $(POD_NAMESPACE)
            - name: RATIONS_LEASE_DURATION_MS
              value: {{ int64 $root.Values.leaseDurationMs | quote }}
            - name: RATIONS_LEASE_RENEW_MS
              value: {{ int64 $root.Values.leaseRenewMs | quote }}
            - name: RATIONS_ORPHAN_RESTORE_MS
              value: {{ int64 $root.Values.orphanRestoreMs | quote }}
            - name: RATIONS_PARTITION
              value: {{ $p | quote }}
            # Named here, not copied: this template must not change when `partitions` or `replicas`
            # does. A running pod follows the slot table instead.
            - name: RATIONS_PARTITIONS
              valueFrom:
                configMapKeyRef:
                  name: {{ $layout }}
                  key: partitions
            - name: RATIONS_LAYOUT_PEERS
              valueFrom:
                configMapKeyRef:
                  name: {{ $layout }}
                  key: pods
            {{- /* In a partition that autoGrow added the two above come from the ConfigMap of the controller,
                   which nobody keeps up to date once autoGrow is off. The chart knows its own pods. */}}
            - name: RATIONS_CHART_PEERS
              valueFrom:
                configMapKeyRef:
                  name: {{ include "rations.fullname" $root }}-layout
                  key: pods
            # The pods make and change this ConfigMap themselves; it is not part of the release.
            - name: RATIONS_SLOT_TABLE_NAME
              value: {{ include "rations.fullname" $root }}-slots
            - name: RATIONS_FORWARD_RETRY_MS
              value: {{ int64 $root.Values.server.forwardRetryMs | quote }}
            - name: RATIONS_DEFAULT_ACKS
              value: {{ $root.Values.defaultAcks | quote }}
            - name: RATIONS_MIN_INSYNC_REPLICAS
              value: {{ int64 $root.Values.minInsyncReplicas | quote }}
            - name: RATIONS_REPLICA_LAG_MAX_MS
              value: {{ int64 $root.Values.replicaLagMaxMs | quote }}
            - name: RATIONS_ACK_TIMEOUT_MS
              value: {{ int64 $root.Values.ackTimeoutMs | quote }}
            - name: RATIONS_EXPIRY_TICK_MS
              value: {{ int64 $root.Values.server.expiryTickMs | quote }}
            {{- with $root.Values.server.shards }}
            - name: RATIONS_SHARDS
              value: {{ int64 . | quote }}
            {{- end }}
            {{- with $root.Values.server.maxFieldNames }}
            - name: RATIONS_MAX_FIELD_NAMES
              value: {{ int64 . | quote }}
            {{- end }}
            {{- with $root.Values.server.logBufferBytes }}
            - name: RATIONS_LOG_BUFFER_BYTES
              value: {{ int64 . | quote }}
            {{- end }}
            {{- range $what := list "Guard" "Warn" }}
            {{- $name := printf "memory%sPercent" $what }}
            {{- $percent := get $root.Values.server $name }}
            {{- /* Not `with`: 0 is a value (off). A missing or empty one is left to the server. */}}
            {{- if not (or (kindIs "invalid" $percent) (eq (toString $percent) "")) }}
            {{- /* No int64: it makes 0 (off) of a text such as 25%. */}}
            {{- if not (regexMatch "^[0-9]+$" (toString $percent)) }}
            {{- fail (printf "server.%s must be a whole number without a sign or a percent sign (0 turns it off), not %q" $name (toString $percent)) }}
            {{- end }}
            - name: RATIONS_MEMORY_{{ upper $what }}_PERCENT
              value: {{ $percent | quote }}
            {{- end }}
            {{- end }}
            {{- range $name, $variable := dict "maxCalls" "RATIONS_MAX_CALLS" "maxCursorBytes" "RATIONS_MAX_CURSOR_BYTES" "maxReplyBytes" "RATIONS_MAX_REPLY_BYTES" }}
            {{- $limit := get $root.Values.server $name }}
            {{- /* As above: 0 is a value (off). Helm reads a large number from a file as a float. */}}
            {{- if not (or (kindIs "invalid" $limit) (eq (toString $limit) "")) }}
            {{- if kindIs "float64" $limit }}
            {{- $limit = ternary (int64 $limit) $limit (eq (floor $limit) $limit) }}
            {{- end }}
            {{- if not (regexMatch "^[0-9]+$" (toString $limit)) }}
            {{- fail (printf "server.%s must be a whole number without a sign or a unit (0 turns the limit off), not %q" $name (toString $limit)) }}
            {{- end }}
            {{- /* The server keeps it in 32 bits, and would not start. By its digits first: int64 fails on a longer one. */}}
            {{- $digits := regexReplaceAll "^0+" (toString $limit) "" }}
            {{- if and (eq $name "maxCalls") (or (gt (len $digits) 10) (gt (int64 $digits) 4294967295)) }}
            {{- fail (printf "server.maxCalls must be at most 4294967295 (0 turns the limit off), not %s" (toString $limit)) }}
            {{- end }}
            - name: {{ $variable }}
              value: {{ $limit | toString | quote }}
            {{- end }}
            {{- end }}
            {{- if $root.Values.persistence.enabled }}
            # Local snapshots on the pod's own volume: a restarted pod
            # resumes from its snapshot, and a partition that lost every pod comes back from them.
            - name: RATIONS_SNAPSHOT_DIR
              value: /data/snapshots
            - name: RATIONS_SNAPSHOT_INTERVAL_SECS
              value: {{ int64 $root.Values.persistence.snapshotIntervalSecs | quote }}
            {{- end }}
            {{- if ($root.Values.dictionaries).volume }}
            # The dictionaries of the analyzers `japanese` and `korean`.
            - name: RATIONS_DICTIONARY_DIR
              value: /dictionaries
            {{- end }}
            {{- if $root.Values.s3.bucket }}
            - name: RATIONS_S3_BUCKET
              value: {{ $root.Values.s3.bucket | quote }}
            - name: RATIONS_S3_PREFIX
              value: {{ $root.Values.s3.prefix | quote }}
            - name: RATIONS_CLUSTER_NAME
              value: {{ default (include "rations.fullname" $root) $root.Values.s3.clusterName | quote }}
            - name: RATIONS_SEGMENT_INTERVAL_MS
              value: {{ int64 $root.Values.s3.segmentIntervalMs | quote }}
            - name: RATIONS_SEGMENT_BYTES
              value: {{ int64 $root.Values.s3.segmentBytes | quote }}
            - name: RATIONS_S3_SNAPSHOT_INTERVAL_SECS
              value: {{ int64 $root.Values.s3.snapshotIntervalSecs | quote }}
            - name: RATIONS_SNAPSHOTS_KEPT
              value: {{ int64 $root.Values.s3.snapshotsKept | quote }}
            {{- with $root.Values.s3.region }}
            - name: RATIONS_S3_REGION
              value: {{ . | quote }}
            {{- end }}
            {{- with $root.Values.s3.endpoint }}
            - name: RATIONS_S3_ENDPOINT
              value: {{ . | quote }}
            {{- end }}
            {{- end }}
            {{- /* Nothing without an endpoint, so that an upgrade restarts no pod because of it. */}}
            {{- with $root.Values.metrics }}
            {{- if .otlpEndpoint }}
            - name: RATIONS_METRICS_OTLP_ENDPOINT
              value: {{ .otlpEndpoint | quote }}
            - name: RATIONS_METRICS_INTERVAL_SECS
              value: {{ int64 .intervalSecs | quote }}
            {{- /* Who sends, so that two releases differ. Not what extraEnv sets: a name that is there
                 twice may be refused by server-side apply. */}}
            {{- $extra := list }}
            {{- range $root.Values.extraEnv }}
            {{- $extra = append $extra .name }}
            {{- end }}
            {{- if not (has "OTEL_SERVICE_NAME" $extra) }}
            - name: OTEL_SERVICE_NAME
              value: {{ include "rations.fullname" $root | quote }}
            {{- end }}
            {{- if not (has "OTEL_RESOURCE_ATTRIBUTES" $extra) }}
            - name: OTEL_RESOURCE_ATTRIBUTES
              value: service.namespace=$(POD_NAMESPACE)
            {{- end }}
            {{- end }}
            {{- end }}
            {{- with $scrapePort }}
            - name: RATIONS_METRICS_LISTEN
              value: {{ printf "0.0.0.0:%s" . | quote }}
            {{- end }}
            {{- with $root.Values.extraEnv }}
            {{- toYaml . | nindent 12 }}
            {{- end }}
          {{- if and $root.Values.s3.bucket $root.Values.s3.existingSecret }}
          envFrom:
            - secretRef:
                name: {{ $root.Values.s3.existingSecret }}
          {{- end }}
          # Ready: the master once it has restored, or a replica. The overall gRPC
          # health status is NOT_SERVING while a master restores from S3.
          readinessProbe:
            grpc:
              port: {{ int $root.Values.port }}
            periodSeconds: 2
            timeoutSeconds: 2
            failureThreshold: 3
          # Alive: the replication service answers whenever the process serves at all, also
          # during a long restore, when the overall status is NOT_SERVING.
          livenessProbe:
            grpc:
              port: {{ int $root.Values.port }}
              service: rations.v1.Replication
            periodSeconds: 5
            timeoutSeconds: 3
            failureThreshold: 6
          startupProbe:
            grpc:
              port: {{ int $root.Values.port }}
              service: rations.v1.Replication
            periodSeconds: 2
            failureThreshold: 60
          {{- if or $root.Values.persistence.enabled ($root.Values.dictionaries).volume }}
          volumeMounts:
            {{- if $root.Values.persistence.enabled }}
            - name: data
              mountPath: /data
            {{- end }}
            {{- if ($root.Values.dictionaries).volume }}
            - name: dictionaries
              mountPath: /dictionaries
              readOnly: true
            {{- end }}
          {{- end }}
          resources:
            {{- toYaml $root.Values.resources | nindent 12 }}
      {{- with ($root.Values.dictionaries).volume }}
      volumes:
        - name: dictionaries
          {{- toYaml . | nindent 10 }}
      {{- end }}
      {{- with $root.Values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $root.Values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $root.Values.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $root.Values.topologySpreadConstraints }}
      topologySpreadConstraints:
        {{- toYaml . | nindent 8 }}
      {{- end }}
  {{- if $root.Values.persistence.enabled }}
  # One volume per pod, kept when the pod is replaced or the StatefulSet is scaled down.
  volumeClaimTemplates:
    - metadata:
        name: data
        labels:
          {{- include "rations.selectorLabels" $root | nindent 10 }}
          rations.io/partition: {{ $p | quote }}
      spec:
        accessModes: [ReadWriteOnce]
        {{- with $root.Values.persistence.storageClass }}
        storageClassName: {{ . | quote }}
        {{- end }}
        resources:
          requests:
            storage: {{ $root.Values.persistence.size | quote }}
  {{- end }}
{{- end -}}
