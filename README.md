# kafka-connect-operator

This tiny operator manages secured Kafka Connect clusters and Connectors on Kubernetes.

This operator is a lighter alternative to the more blooted Strimzi operator, and it's more flexible because it allows you to define any Kafka cluster and authentication, like AWS MSK IAM auth.

> Note: After 4 years the Strimzi operator has also introduced the option to define your custom authentication: https://github.com/strimzi/strimzi-kafka-operator/pull/11760

## Quick Starts

Prerequisites

- kind: https://github.com/kubernetes-sigs/kind

Start the Kubernetes cluster locally

```bash
kind create cluster
```

### Deploy the Operator

Deploy the kafka-connect-operator

```bash
make deploy IMG=ghcr.io/b1zzu/kafka-connect-operator:latest
```

This will deploy the `latest` version of the operator to the `kafka-connect-operator` namespace.

Follow the deployment of the operator:

```bash
kubectl get pod -n kafka-connect-operator --watch
```

You can also follow the operator’s log:

```bash
kubectl logs deployment/kafka-connect-controller-manager -n kafka-connect-operator -f
```

### Deploy an Apache Kafka Connect cluster

To run a Kafka Connect cluster you need a Kafka cluster. Any Kafka cluster reachable from Kubernetes works, for example:

- **Sample config**: the single-node Kafka cluster in `config/kafka`, the quickest option for testing and the one used below (bootstrap: `kafka:9092`).
- **Strimzi**: a Kafka cluster managed by the [Strimzi](https://strimzi.io) operator.
- **AWS MSK**: a managed cluster on AWS, see [AWS MSK IAM](#aws-msk-iam) for the authentication.

Deploy the sample Kafka cluster:

```bash
kubectl apply -k config/kafka -n default
```

<details>
<summary>Or deploy Kafka with Strimzi</summary>

```bash
kubectl create -f 'https://strimzi.io/install/latest?namespace=default' -n default
kubectl apply -f 'https://strimzi.io/examples/latest/kafka/kafka-single-node.yaml' -n default
```

Then use `bootstrap.servers: my-cluster-kafka-bootstrap:9092` in the Cluster below.

</details>

Deploy the Kafka Connect cluster:

```bash
kubectl apply -f - <<EOF
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  replicas: 1
  config:
    bootstrap.servers: kafka:9092
    key.converter: org.apache.kafka.connect.json.JsonConverter
    value.converter: org.apache.kafka.connect.json.JsonConverter
    group.id: connect-my-cluster
    config.storage.topic: connect-my-cluster-configs
    offset.storage.topic: connect-my-cluster-offsets
    status.storage.topic: connect-my-cluster-status
    config.storage.replication.factor: "1"
    offset.storage.replication.factor: "1"
    status.storage.replication.factor: "1"
EOF
```

Follow the deployment of the Kafka Connect cluster:

```bash
kubectl get pod -n default --watch
```

You can also follow the cluster’s log:

```bash
kubectl logs deployment/my-cluster-connect -n default -f
```

### Deploy a Connector

Deploy a connector to your Kafka Connect cluster:

```bash
kubectl apply -f - <<EOF
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Connector
metadata:
  name: my-connector
spec:
  cluster:
    name: my-cluster
  config:
    connector.class: org.apache.kafka.connect.mirror.MirrorSourceConnector
    tasks.max: "1"
    source.cluster.alias: source
    target.cluster.alias: target
    source.cluster.bootstrap.servers: kafka:9092
    target.cluster.bootstrap.servers: kafka:9092
    topics: example-a
    replication.policy.class: org.apache.kafka.connect.mirror.DefaultReplicationPolicy
    transforms: rename
    transforms.rename.type: org.apache.kafka.connect.transforms.RegexRouter
    transforms.rename.regex: topic-a
    transforms.rename.replacement: topic-b
EOF
```

Check the connector status:

```bash
kubectl describe connector my-connector -o yaml
```

## Reference

### Cluster

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: NAME
spec:
  # Number of Kafka Connect replicas (optional, defaults to 1)
  replicas: 2

  # The Kafka Connect image to use (optional)
  image: docker.io/apache/kafka:4.2.0

  # Secrets used to pull images from private registries (optional)
  # Applied to the pod, so they also apply to the OCI image volumes used for
  # plugins, libraries, the JMX exporter and the JSON layout.
  imagePullSecrets:
    - name: my-registry-credentials

  # Kafka Connect configuration
  # See: https://kafka.apache.org/41/configuration/kafka-connect-configs/
  # Keys managed by the operator (listeners, rest.advertised.*, rest.extension.classes,
  # config.providers.env.*, config.providers.file.class and the config.providers.*
  # namespace used by configProviders) are rejected. plugin.path is additionally
  # rejected once plugins or additionalPluginPaths is set.
  config:
    # Kafka cluster connection
    bootstrap.servers: <string>

    # Converters
    key.converter: <string>
    value.converter: <string>

    # Connect cluster identification
    group.id: <string>

    # Internal topics
    config.storage.topic: <string>
    offset.storage.topic: <string>
    status.storage.topic: <string>

  # Plugins to mount from OCI images (optional)
  # Each plugin image is mounted read-only at /plugins/{name}
  # The operator automatically configures plugin.path
  plugins:
    - name: my-plugin
      image: registry.example.com/my-plugin:1.0
      pullPolicy: IfNotPresent # optional (Always, Never, IfNotPresent)

  # Extra directories to add to plugin.path (optional)
  # Appended after the /plugins/{name} directories, e.g. plugins baked into a custom image
  # Each entry must be an absolute path without commas or control characters
  additionalPluginPaths:
    - /opt/connectors

  # Libraries to mount on the shared classpath from OCI images (optional)
  # Each library image is mounted read-only at /libraries/{name}
  # The operator automatically sets the CLASSPATH environment variable
  libraries:
    - name: msk-iam-auth
      image: ghcr.io/b1zzu/kafka-connect-library/msk-iam-auth:2.4.0
      pullPolicy: IfNotPresent # optional (Always, Never, IfNotPresent)

  # Secrets to mount into the pods (optional)
  # Each secret is mounted read-only at /secrets/{name}
  secrets:
    - name: my-keystore
      secretRef:
        name: my-keystore

  # Extra config providers (optional, see "Config Providers" section below)
  # Appended after the operator-managed env and file providers in config.providers.
  # The names env and file are reserved.
  configProviders:
    - name: dir
      class: org.apache.kafka.common.config.provider.DirectoryConfigProvider
      # Passed as config.providers.{name}.param.{key} (optional)
      params:
        allowed.paths: /secrets

  # Network policy configuration (optional)
  networkPolicy:
    # Set to false to disable automatic NetworkPolicy creation
    enabled: true

  # Custom annotations for the Service (optional)
  # Useful for ingress controllers and load balancer configuration.
  serviceAnnotations:
    service.beta.kubernetes.io/aws-load-balancer-type: nlb

  # Custom annotations for the ServiceAccount (optional)
  # The operator creates a dedicated ServiceAccount per Cluster.
  # Use this for e.g. AWS IRSA role bindings.
  serviceAccountAnnotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/my-role

  # Custom annotations for the Deployment (optional)
  deploymentAnnotations:
    prometheus.io/scrape: "true"

  # Custom labels for the Deployment (optional)
  deploymentLabels:
    app: kafka-connect

  # Extra annotations for the Pods (optional)
  # Merged with internal annotations; rejected if it sets an internal key (config/hash).
  podAnnotations:
    vault.hashicorp.com/agent-inject: "true"

  # Extra labels for the Pods (optional)
  # Applied only to the pod template, NOT to the Deployment selector.
  # Merged with internal labels; rejected if it sets an internal key
  # (app.kubernetes.io/name, app.kubernetes.io/instance).
  podLabels:
    team: platform

  # Replace the operator default CPU/memory requests and limits for the Kafka Connect container (optional)
  # Default: requests: {cpu: 250m, memory: 1Gi}, limits: {cpu: 1000m, memory: 4Gi}
  # To remove requests and limits entirely, set resources to {}, to remove the default
  resources:
    requests:
      cpu: 250m
      memory: 1Gi
    limits:
      cpu: 1000m
      memory: 4Gi

  # Merged with the operator default startup probe timing/thresholds (optional)
  # The probe itself is fixed (HTTP GET /health) and not configurable, only its timing/thresholds are.
  # Default: periodSeconds: 10, timeoutSeconds: 5, failureThreshold: 30
  startupProbe:
    periodSeconds: 10
    timeoutSeconds: 5
    failureThreshold: 30

  # Merged with the operator default readiness probe timing/thresholds (optional)
  # The probe itself is fixed (HTTP GET /health) and not configurable, only its timing/thresholds are.
  # Default: periodSeconds: 5, timeoutSeconds: 3, failureThreshold: 3
  readinessProbe:
    periodSeconds: 5
    timeoutSeconds: 3
    failureThreshold: 3

  # Merged with the operator default liveness probe timing/thresholds (optional)
  # The probe itself is fixed (HTTP GET /health) and not configurable, only its timing/thresholds are.
  # Default: periodSeconds: 10, timeoutSeconds: 5, failureThreshold: 3
  livenessProbe:
    periodSeconds: 10
    timeoutSeconds: 5
    failureThreshold: 3

  # Topology spread constraints for pod scheduling (optional)
  # If labelSelector is not defined, Kubernetes uses the same selector as the deployment.
  # See: https://kubernetes.io/docs/concepts/scheduling-eviction/topology-spread-constraints/
  topologySpreadConstraints:
    - maxSkew: 1
      topologyKey: topology.kubernetes.io/zone
      whenUnsatisfiable: DoNotSchedule
      labelSelector:
        matchLabels:
          app.kubernetes.io/name: kafka-connect

  # Affinity defines scheduling constraints for pods including node affinity,
  # pod affinity, and pod anti-affinity (optional)
  # See: https://kubernetes.io/docs/concepts/scheduling-eviction/assign-pod-node/#affinity-and-anti-affinity
  affinity:
    nodeAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        nodeSelectorTerms:
          - matchExpressions:
              - key: topology.kubernetes.io/zone
                operator: In
                values:
                  - eu-west-1a

  # Tolerations allow pods to be scheduled on nodes with matching taints (optional)
  # See: https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/
  tolerations:
    - key: "dedicated"
      operator: "Equal"
      value: "kafka"
      effect: "NoSchedule"

  # NodeSelector restricts pods to nodes whose labels match all the given key/value pairs (optional)
  # See: https://kubernetes.io/docs/concepts/scheduling-eviction/assign-pod-node/#nodeselector
  nodeSelector:
    kubernetes.io/os: linux
    node-role.kubernetes.io/kafka-connect: ""

  # Name of the PriorityClass assigned to the pods (optional)
  # See: https://kubernetes.io/docs/concepts/scheduling-eviction/pod-priority-preemption/
  priorityClassName: kafka-connect

  # Log4j2 logging configuration (optional)
  logging:
    # Root logger level (optional, defaults to INFO)
    # Values: OFF, FATAL, ERROR, WARN, INFO, DEBUG, TRACE, ALL
    level: INFO

    # Per-logger level overrides (optional)
    loggers:
      - name: org.apache.kafka.connect
        level: WARN
      - name: io.debezium
        level: DEBUG

    # Enable structured JSON logging (optional, disabled by default, see "Logging" section below)
    log4jJsonLayout: {}

  # Maximum number of pods that can be unavailable during voluntary disruptions (optional)
  # Used in the PodDisruptionBudget. Can be an absolute number (e.g. 1) or a percentage (e.g. "25%").
  # Defaults to 1 when not set.
  maxUnavailable: 1

  # Extra environment variables for the Kafka Connect container (optional)
  # Variables named CONNECT_* can be used in connector configs with ${env:NAME}.
  # CONNECT_REST_ADVERTISED_HOST_NAME, KAFKA_HEAP_OPTS, KAFKA_LOG4J_OPTS, KAFKA_OPTS
  # and CLASSPATH are managed by the operator and rejected.
  env:
    - name: CONNECT_DB_HOST
      value: db.example.com
```

**Annotations:**

| Annotation                                     | Values     | Description               |
| ---------------------------------------------- | ---------- | ------------------------- |
| `kafka-connect.b1zzu.net/pause-reconciliation` | `true`     | Pause reconciliation loop |

### Connector

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Connector
metadata:
  name: NAME
spec:
  # Reference to the Kafka Connect cluster (required)
  # Note: it must be in the same namespace
  cluster:
    name: NAME

  # Desired connector state (optional, defaults to running)
  # Values: running, paused, stopped
  state: running

  # Connector configuration
  # Source connectors: https://kafka.apache.org/41/configuration/kafka-connect-configs/#source-connector-configs
  # Sink connectors: https://kafka.apache.org/41/configuration/kafka-connect-configs/#sink-connector-configs
  # MirrorMaker: https://kafka.apache.org/41/configuration/mirrormaker-configs/
  config:
    # Connector class (required)
    connector.class: <string>

    # ...

  # ConfigMap reference for exporting offsets (optional)
  exportOffsets:
    configMapRef:
      name: my-connector-offsets

  # ConfigMap reference for importing offsets (optional)
  importOffsets:
    configMapRef:
      name: my-connector-offsets

  # Automatic restart of the failed connector and tasks (optional, see "Restart" section below)
  autoRestart:
    # Restart the connector and its tasks when they are FAILED (optional, defaults to true)
    enabled: true
    # Maximum number of consecutive automatic restarts (optional, unlimited when not set)
    maxRestarts: 10
```

When a connector is created with state `paused` or `stopped`, the operator passes `initial_state` to the Kafka Connect API so the connector never starts running. This is useful for offset migration workflows where you need to configure offsets before the connector starts.

**Annotations:**

| Annotation                                     | Values                      | Description                                                                 |
| ---------------------------------------------- | --------------------------- | --------------------------------------------------------------------------- |
| `kafka-connect.b1zzu.net/pause-reconciliation` | `true`                      | Pause reconciliation loop                                                   |
| `kafka-connect.b1zzu.net/restart`              | `true`                      | Trigger a manual connector restart                                          |
| `kafka-connect.b1zzu.net/restart-task`         | task ID (e.g. `0`)          | Trigger a manual restart of a single task                                   |
| `kafka-connect.b1zzu.net/offsets`              | `export`, `import`, `reset` | Trigger an offset operation (see [Offsets Management](#offsets-management)) |

Annotations are removed automatically after the operation completes. And the operation result is logged as a Kubernetes Event.

### Restart

**Automatic restart:** When the desired state is `running`, the operator restarts a connector or tasks in `FAILED` state. It uses a single `POST /connectors/<name>/restart?includeTasks=true&onlyFailed=true` request ([KIP-745](https://cwiki.apache.org/confluence/display/KAFKA/KIP-745%3A+Connect+API+to+restart+connector+and+tasks)), so only the failed connector and the failed tasks are restarted, while the running tasks are left untouched. This requires Kafka Connect with KIP-745 support (Apache Kafka 3.0 or later): older workers ignore the parameters and restart only the connector. Only `FAILED` triggers a restart: a connector or task that is `UNASSIGNED` (not scheduled yet, still starting, or during a rebalance) is not restarted and does not reset the count.

The first restart happens as soon as the failure is detected, except within the grace period of 3 minutes (manager flag `--connector-auto-restart-grace-period`) after the Connector is created or its config updated. During that time the operator does not restart it, so Kafka Connect can apply the new config first, and the failure does not count toward `maxRestarts`. A config update does not reset the count: it is reset only once the connector is running, as described below.

After `n` consecutive restarts, the operator waits `n^2 + n` minutes before the next one, capped at 60 minutes: it waits 2, 6, 12, 20, 30, 42, 56, then 60 minutes between restarts, so the restarts happen at 0, 2, 8, 20, 40, 70, 112 and 168 minutes, and then every 60 minutes. Once the backoff after the last restart has passed, the next reconciliation that finds the connector and all its tasks running resets the count.

A connector that runs for longer than the backoff before failing again is never stopped by `maxRestarts`. For example, take a task that fails 3 minutes after it starts. The operator restarts it, finds it running and resets the count after 2 minutes, then restarts it again as a first restart when it fails. Use `enabled: false` for connectors that should not be restarted in this case.

The policy is configured with `spec.autoRestart`:

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Connector
metadata:
  name: my-connector
spec:
  autoRestart:
    enabled: true   # defaults to true, set to false to never restart automatically
    maxRestarts: 5  # defaults to unlimited
  # ...
```

The consecutive restarts are tracked in `status.autoRestart.restartCount` and `status.autoRestart.lastRestartAt`, while `status.restartCount` and `status.lastRestartAt` count every restart (automatic and manual) for the lifetime of the Connector. Each automatic restart emits a `Restarted` Event.

When `maxRestarts` is reached and the connector is still failed, the operator stops restarting it, emits an `AutoRestartLimitReached` Warning Event and sets the `AutoRestartLimitReached` condition to `True`. The condition is removed when the count is reset or `maxRestarts` is raised above it. To retry, fix the cause (for example the connector config) or restart the connector manually (see below). Neither resets the count: if the connector runs, the count is reset once the backoff has passed. If the connector fails again before the count is reset, the operator does not restart it.

Setting `enabled: false` clears the count and the condition, so the connector starts with a clean count when auto-restart is enabled again. While the desired state is not `running`, the operator neither restarts the connector nor changes the count or the condition. This also applies to `enabled: false`: the count and the condition are only cleared once the desired state is `running` again, so disabling and re-enabling auto-restart while the connector is paused or stopped keeps the old count.

**Manual restart:** To manually trigger a restart of a connector (e.g. to pick up external configuration changes), annotate the Connector CR:

```bash
kubectl annotate connector my-connector kafka-connect.b1zzu.net/restart=true
```

The operator will restart the connector and automatically remove the annotation afterward. A manual restart does not change the automatic restart count.

### Offsets Management

The operator supports exporting, importing, and resetting connector offsets. These operations are useful for migrating connectors between clusters or resetting consumption positions.

Offset operations are triggered by setting the `kafka-connect.b1zzu.net/offsets` annotation on the Connector CR (see [Connector](#connector) reference for the full spec including `exportOffsets` and `importOffsets` fields).

**Export offsets** to a ConfigMap (works in any connector state):

```bash
kubectl annotate connector my-connector kafka-connect.b1zzu.net/offsets=export
```

The operator exports the offsets to the ConfigMap specified in `spec.exportOffsets.configMapRef`, creating it if it doesn't exist.

**Import offsets** from a ConfigMap (connector must be `stopped`):

```bash
kubectl annotate connector my-connector kafka-connect.b1zzu.net/offsets=import
```

The operator reads offsets from the ConfigMap specified in `spec.importOffsets.configMapRef` and patches them into Kafka Connect. If the connector is not stopped, the annotation is kept and the operation is retried on the next reconciliation.

**Reset offsets** (connector must be `stopped`):

```bash
kubectl annotate connector my-connector kafka-connect.b1zzu.net/offsets=reset
```

The operator deletes all offsets for the connector. No ConfigMap reference is needed for reset.

After a successful operation the annotation is removed automatically, a Kubernetes event is emitted (`ExportedOffsets`, `ImportedOffsets`, or `ResetOffsets`), and a timestamp is recorded in the connector status (`lastExportedOffsetsAt`, `lastImportedOffsetsAt`, or `lastResetOffsetsAt`).

### Network Security

The operator automatically creates NetworkPolicies for each Kafka Connect cluster to secure the REST API (port 8083). By default, only the operator and other pods in the same cluster can access the Kafka Connect API.

The operator will automatically detect the namespace where it's running to set-up the cross-namespace ingress policy.

**To disable NetworkPolicies:**
If you need to disable NetworkPolicy creation (not recommended for production), add the following to your Cluster:

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  networkPolicy:
    enabled: false
  # ...
```

### Plugins

Plugins listed in `spec.plugins` are mounted from OCI images as read-only volumes at `/plugins/{name}`.
The operator automatically sets `plugin.path` in the Kafka Connect configuration to include all
plugin mount directories, followed by the directories listed in `spec.additionalPluginPaths`.
Setting `plugin.path` in `spec.config` is an error when `spec.plugins` or `spec.additionalPluginPaths`
is defined.

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  plugins:
    - name: debezium-postgres
      image: ghcr.io/example/debezium-postgres:2.5
    - name: s3-sink
      image: ghcr.io/example/s3-sink:1.0
      pullPolicy: Always
  # ...
```

Each plugin requires:

- `name` - identifier used for the volume and mount path (`/plugins/{name}`)
- `image` - OCI image reference containing the plugin artifacts

Optional:

- `pullPolicy` - one of `Always`, `Never`, `IfNotPresent` (defaults to `Always` for `:latest` tags, `IfNotPresent` otherwise)

Plugins that are already in the container, for example baked into a custom `spec.image`, are added
with `spec.additionalPluginPaths`. Each entry must be an absolute path without commas or control
characters, and entries must be unique:

```yaml
spec:
  image: registry.example.com/my-kafka-connect:4.2.0
  plugins:
    - name: s3-sink
      image: ghcr.io/example/s3-sink:1.0
  additionalPluginPaths:
    - /opt/connectors
```

With this spec the operator sets `plugin.path=/plugins/s3-sink,/opt/connectors`.

### Libraries

Libraries listed in `spec.libraries` are mounted from OCI images as read-only volumes at `/libraries/{name}`.
The operator automatically sets the `CLASSPATH` environment variable to include all library mount
directories (using Java wildcard syntax `/libraries/{name}/*`). The `kafka-run-class.sh` script
respects a pre-existing `CLASSPATH` and prepends it to Kafka's own classpath.

Unlike plugins (which use isolated classloaders via `plugin.path`), libraries are loaded on the
shared classpath. Use libraries for JARs that must be visible to the Kafka Connect framework itself,
such as authentication providers or custom SASL mechanisms.

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  libraries:
    - name: msk-iam-auth
      image: ghcr.io/b1zzu/kafka-connect-library/msk-iam-auth:2.4.0
  # ...
```

Pre-built plugin and library images for common use cases are published by [kafka-connect-library](https://github.com/b1zzu/kafka-connect-library).
You can also use any OCI image containing JAR files.

Each library requires:

- `name` - identifier used for the volume and mount path (`/libraries/{name}`)
- `image` - OCI image reference containing the library artifacts

Optional:

- `pullPolicy` - one of `Always`, `Never`, `IfNotPresent` (defaults to `Always` for `:latest` tags, `IfNotPresent` otherwise)

### Secrets

Secrets listed in `spec.secrets` are mounted read-only at `/secrets/{name}`. Use the
[FileConfigProvider](https://kafka.apache.org/41/configuration/configuration-providers/#fileconfigprovider)
(enabled by default) to reference secret files in your connector or cluster config:

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  secrets:
    - name: my-keystore
      secretRef:
        name: my-keystore
  config:
    ssl.truststore.location: /secrets/my-keystore/truststore.jks
    ssl.truststore.password: "${file:/secrets/my-keystore/truststore.password:password}"
    # ...
```

Secret content changes do not trigger a cluster restart.

### Config Providers

The operator owns `config.providers` and always configures two
[config providers](https://kafka.apache.org/41/configuration/configuration-providers/):

- `env` - `EnvVarConfigProvider`, limited to variables matching `^CONNECT_.*`
- `file` - `FileConfigProvider`

Additional providers listed in `spec.configProviders` are appended after them. For each provider the
operator sets `config.providers.{name}.class` and one `config.providers.{name}.param.{key}` per entry
in `params`. `config.providers` and `config.providers.*` keys are rejected in `spec.config`, and so are
the reserved names `env` and `file`.

For example, the Kafka built-in `DirectoryConfigProvider` reads every key of a mounted Secret:

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  secrets:
    - name: db
      secretRef:
        name: db-credentials
  configProviders:
    - name: dir
      class: org.apache.kafka.common.config.provider.DirectoryConfigProvider
      params:
        allowed.paths: /secrets
  # ...
```

Then reference the keys in a Connector:

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Connector
metadata:
  name: my-connector
spec:
  cluster:
    name: my-cluster
  config:
    connection.password: "${dir:/secrets/db:password}"
    # ...
```

Placeholders are resolved when a connector starts or is reconfigured, so a rotated Secret value is
picked up only after the connector restarts.

Providers that are not part of Kafka, such as AWS Secrets Manager or HashiCorp Vault providers,
are shipped as JARs: mount them with `spec.libraries` (see [Libraries](#libraries)) so they are on
the classpath of the Kafka Connect worker.

## Authentication

### AWS MSK IAM

The [aws-msk-iam-auth](https://github.com/aws/aws-msk-iam-auth) library enables Kafka Connect
to authenticate with Amazon MSK using IAM. [kafka-connect-library](https://github.com/b1zzu/kafka-connect-library) provides a pre-built image at
`ghcr.io/b1zzu/kafka-connect-library/msk-iam-auth` that is kept up-to-date automatically.
Use `spec.libraries` to mount it and `spec.config` for the standard Kafka Connect SASL properties.

**IRSA-based authentication (recommended on EKS):**

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  libraries:
    - name: msk-iam-auth
      image: ghcr.io/b1zzu/kafka-connect-library/msk-iam-auth:2.4.0

  serviceAccountAnnotations:
    eks.amazonaws.com/role-arn: "arn:aws:iam::123456789012:role/my-role"

  config:
    bootstrap.servers: b-1.my-msk-cluster.kafka.us-east-1.amazonaws.com:9098
    security.protocol: SASL_SSL
    sasl.mechanism: AWS_MSK_IAM
    sasl.jaas.config: "software.amazon.msk.auth.iam.IAMLoginModule required;"
    sasl.client.callback.handler.class: "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
    # ...
```

The operator creates a dedicated ServiceAccount per Cluster. The `serviceAccountAnnotations` field
binds it to an IAM role via IRSA so that pods automatically receive temporary credentials.

The same SASL properties apply to connectors that connect to MSK-backed source or target clusters
(e.g. MirrorMaker). Set the prefixed variants (`producer.override.sasl.*`, `consumer.override.sasl.*`,
or connector-specific properties) in the Connector's `spec.config` as needed.

## Monitoring

Prometheus metrics collection is opt-in via `spec.metrics.jmxExporter`. When enabled, the operator attaches the [Prometheus JMX Exporter](https://github.com/prometheus/jmx_exporter) Java agent to the Kafka Connect process. Metrics are exposed on port `9404` at `/metrics`.

By default, a curated subset of the [Grafana Kafka Connect mixin](https://github.com/grafana/jsonnet-libs/blob/master/kafka-mixin/jmx/kafka_connect.yml) rules is used, covering Kafka Connect worker, connector, and task metrics. This default configuration works out-of-the-box with the mixin's [Connect Overview dashboard](https://github.com/grafana/jsonnet-libs/blob/master/kafka-mixin/dashboards_out/connect-overview.json).

**Enable metrics:**

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  metrics:
    jmxExporter: {}
  # ...
```

**Use a custom JMX Exporter image:**

```yaml
spec:
  metrics:
    jmxExporter:
      image: custom-registry/jmx-exporter:1.5.0
      pullPolicy: Always
```

**Use a custom JMX Exporter configuration:**

```yaml
spec:
  metrics:
    jmxExporter:
      config: |
        rules:
        - pattern: ".*"
```

**Prometheus pod annotations:**

```yaml
spec:
  metrics:
    jmxExporter: {}
  podAnnotations:
    prometheus.io/scrape: "true"
    prometheus.io/port: "9404"
    prometheus.io/path: "/metrics"
```

**Prometheus Operator PodMonitor:**

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: my-cluster-connect
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: kafka-connect
      app.kubernetes.io/instance: my-cluster
  podMetricsEndpoints:
    - port: metrics
      path: /metrics
```

### Operator Metrics

The operator itself exposes Prometheus metrics on the HTTPS port `8443` of the `kafka-connect-controller-manager-metrics-service` Service. Besides the default [controller-runtime metrics](https://book.kubebuilder.io/reference/metrics-reference.html) (reconciliations, workqueues, Kubernetes API requests), it exposes the following metrics:

- `kafka_connect_operator_connector_ready` (gauge; labels `resource_namespace`, `name`, `cluster`, `status`): `1` for the `status` (`true`, `false`, `unknown`) matching the Connector `Ready` condition, `0` for the other two. A missing condition is `unknown`.
- `kafka_connect_operator_connector_state` (gauge; labels `resource_namespace`, `name`, `cluster`, `state`): `1` for the connector state reported by Kafka Connect (`running`, `paused`, `stopped`, `failed`, `unassigned`, `restarting`), `0` for the others. All `0` until the first status sync.
- `kafka_connect_operator_connector_tasks` (gauge; labels `resource_namespace`, `name`, `cluster`, `state`): Number of tasks by state (`running`, `paused`, `failed`, `unassigned`, `restarting`), `0` when there are none.
- `kafka_connect_operator_cluster_available` (gauge; labels `resource_namespace`, `name`): `1` if the Cluster `Available` condition is `True`, `0` otherwise.
- `kafka_connect_operator_connector_restarts_total` (counter; labels `resource_namespace`, `name`, `cluster`, `trigger`): Restart actions performed by the operator; `trigger` is `manual` (`restart` or `restart-task` annotation) or `auto` (failed connector or tasks). One `auto` action may restart the connector and several tasks.
- `kafka_connect_operator_kafka_connect_requests_total` (counter; labels `resource_namespace`, `cluster`, `method`, `code`): Requests to the Kafka Connect REST API; `code` is `error` when no response was received.
- `kafka_connect_operator_kafka_connect_request_duration_seconds` (histogram; labels `resource_namespace`, `cluster`, `method`): Latency of the Kafka Connect REST API requests (classic and native histogram).

The `resource_namespace` label is the namespace of the Connector or Cluster. It is not called `namespace` so that it does not collide with the `namespace` label Prometheus attaches to the scraped target (the namespace of the operator).

To scrape them, enable `../prometheus` in `config/default/kustomization.yaml` (requires the Prometheus Operator) and bind the `kafka-connect-metrics-reader` ClusterRole to the Prometheus ServiceAccount.

## Logging

The operator preconfigures Kafka Connect to log directly to standard output (console) using a plain Log4j2 `PatternLayout`.

File-based logging is disabled — the container only writes to stdout/stderr, following the twelve-factor app methodology for containers.

The root logger level defaults to `INFO`. You can change it and add per-logger overrides via `spec.logging`:

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  logging:
    level: WARN
    loggers:
      - name: org.apache.kafka.connect.runtime
        level: DEBUG
      - name: io.debezium
        level: TRACE
  # ...
```

Supported levels: `OFF`, `FATAL`, `ERROR`, `WARN`, `INFO`, `DEBUG`, `TRACE`, `ALL`.

Logging changes are applied **without restarting pods**. The operator sets `monitorInterval=30` in the Log4j2 configuration, so Log4j2 automatically reloads the config file every 30 seconds when the mounted ConfigMap is updated by Kubernetes. This means changes to `spec.logging` (both root level and per-logger overrides) take effect within 30 seconds with zero downtime.

### JSON Logging

Set `spec.logging.log4jJsonLayout: {}` to switch the console appender to the [Log4j2 `JsonTemplateLayout`](https://logging.apache.org/log4j/2.x/manual/json-template-layout.html) with the default ECS template, so logs are ready for ingestion by log aggregation systems (e.g. Elasticsearch, Loki, CloudWatch) without additional parsing:

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  logging:
    log4jJsonLayout: {}
  # ...
```

Enabling `log4jJsonLayout` mounts the `log4j-layout-template-json` JAR (via an OCI image volume) and adds it to the `CLASSPATH`. You can override the image and pull policy:

```yaml
spec:
  logging:
    log4jJsonLayout:
      image: ghcr.io/b1zzu/kafka-connect-library/log4j-layout-template-json:2.26.1
      pullPolicy: IfNotPresent
```

## JVM Options

By default the heap is sized to 75% of the container memory limit (`KAFKA_HEAP_OPTS=-XX:MaxRAMPercentage=75.0`), so in most cases there is no need to tweak the JVM: changing `spec.resources.limits.memory` is enough. `spec.jvmOptions` overrides it:

```yaml
apiVersion: kafka-connect.b1zzu.net/v1alpha1
kind: Cluster
metadata:
  name: my-cluster
spec:
  jvmOptions:
    # Replaces KAFKA_HEAP_OPTS (optional)
    heapOpts: "-Xms2g -Xmx2g"
    # Appended to KAFKA_OPTS (optional)
    extraOpts:
      - -XX:+ExitOnOutOfMemoryError
      - -Dnetworkaddress.cache.ttl=60
  # ...
```

Each `extraOpts` entry must be a single JVM argument without whitespace. They are added to `KAFKA_OPTS` after the JMX Exporter agent (when `spec.metrics.jmxExporter` is set). `kafka-run-class.sh` puts `KAFKA_OPTS` last on the `java` command line, so these options take precedence over its defaults (for example the G1 settings in `KAFKA_JVM_PERFORMANCE_OPTS`). To replace `KAFKA_JVM_PERFORMANCE_OPTS` or `KAFKA_GC_LOG_OPTS` entirely, set them with `spec.env`.

Changing `spec.jvmOptions` restarts the Kafka Connect pods.

## Development

### My Workspace

This Development tutorial is based on my workspaces, so if you are facing issue try to imitate it as much as possible

- Fedora 43
- go version 1.25.7
- podman version 5.7.1
- kind version 0.31.0
- kubectl version 1.34.3
- make version 4.4.1

### Local Development

Use kind (works with Podman)

```bash
kind create cluster
```

Deploy a single-node Kafka cluster (or use Strimzi or MSK, see [Deploy an Apache Kafka Connect cluster](#deploy-an-apache-kafka-connect-cluster))

```bash
kubectl apply -k config/kafka -n default
```

Install the CRDs

```bash
make install
```

Deploy the samples

```bash
kubectl apply -k config/samples
```

Then start the controller locally:

> Note: Because the operator is running locally while the Kafka Connect cluster is running
>       in kind. When the operator is started using `make run` it will attempt to run kubectl
>       port-forward on a local random port as a child process.

```bash
make run
```

The sample will deploy a Kafka Connect cluster with the name `my-cluster` when you will start the manager locally.

## Contributing

**NOTE:** Run `make help` for more information on all potential `make` targets

More information can be found via the [Kubebuilder Documentation](https://book.kubebuilder.io/introduction.html)

## License

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
