/*
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// ClusterSpec defines the desired state of Cluster
type ClusterSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file
	// The following markers will use OpenAPI v3 schema to validate the value
	// More info: https://book.kubebuilder.io/reference/markers/crd-validation.html

	// Number of Kafka Connect replicas to run
	// +optional
	// +kubebuilder:validation:Minimum:=0
	Replicas *int32 `json:"replicas,omitempty"`

	// Image used to deploy Kafka Connect, it should be based on docker.io/apache/kafka
	// +optional
	// +kubebuilder:default="docker.io/apache/kafka:4.4.0"
	Image *string `json:"image,omitempty"`

	// ImagePullSecrets is a list of Secrets in the Cluster namespace used to pull the
	// Kafka Connect image and the OCI image volumes (plugins, libraries, JMX exporter
	// and JSON layout).
	// +optional
	// +listType=map
	// +listMapKey=name
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// Kafka Connect configs: https://kafka.apache.org/41/configuration/kafka-connect-configs/
	// Keys managed by the operator (listeners, rest.advertised.*, rest.extension.classes,
	// config.providers.env.*, config.providers.file.class and the config.providers.*
	// namespace used by spec.configProviders) are rejected. plugin.path is additionally
	// rejected at reconcile time once spec.plugins or spec.additionalPluginPaths is set.
	// Mirrored by reservedConfigKeys in internal/controller/cluster_resources.go.
	// +optional
	// +kubebuilder:validation:MaxProperties=256
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['listeners', 'rest.advertised.host.name', 'rest.advertised.listener', 'rest.advertised.port', 'rest.extension.classes', 'config.providers.env.class', 'config.providers.env.param.allowlist.pattern', 'config.providers.file.class']) && k != 'config.providers' && !k.startsWith('config.providers.'))",message="the config key is managed by the operator"
	Config map[string]string `json:"config"`

	// Plugins is a list of Kafka Connect plugins to mount from OCI images.
	// Each plugin image is mounted as a read-only volume in the Kafka Connect container.
	// The operator automatically configures plugin.path to include all plugin mount directories.
	// +optional
	// +listType=map
	// +listMapKey=name
	Plugins []Plugin `json:"plugins,omitempty"`

	// AdditionalPluginPaths is a list of directories inside the Kafka Connect container,
	// for example plugins baked into a custom image, that the operator appends to
	// plugin.path after the /plugins/{name} directories of spec.plugins.
	// Each entry must be an absolute path and must not contain commas or control characters.
	// +optional
	// +listType=set
	// +kubebuilder:validation:items:Pattern=`^/[^,[:cntrl:]]*$`
	AdditionalPluginPaths []string `json:"additionalPluginPaths,omitempty"`

	// Libraries is a list of shared classpath libraries to mount from OCI images.
	// Each library image is mounted as a read-only volume at /libraries/{name} and
	// added to the CLASSPATH environment variable. Unlike plugins (which use isolated
	// classloaders via plugin.path), libraries are loaded on the shared classpath.
	// +optional
	// +listType=map
	// +listMapKey=name
	Libraries []Library `json:"libraries,omitempty"`

	// Secrets is a list of Kubernetes Secrets to mount into the Kafka Connect pods.
	// Each Secret is mounted read-only at /secrets/{name}.
	// Secret content changes do not trigger pod restarts because the operator does not
	// control secret content. Kubernetes handles secret volume updates automatically
	// via the kubelet's periodic sync.
	// +optional
	// +listType=map
	// +listMapKey=name
	Secrets []SecretMount `json:"secrets,omitempty"`

	// ConfigProviders is a list of additional Kafka config providers.
	// They are appended after the operator-managed env and file providers in config.providers,
	// so the names env and file are reserved. Provider JARs that are not part of
	// Kafka can be added to the classpath with libraries.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['env', 'file'])",message="the config provider name is reserved for the operator"
	ConfigProviders []ConfigProvider `json:"configProviders,omitempty"`

	// NetworkPolicy configuration
	// +optional
	NetworkPolicy *NetworkPolicyConfig `json:"networkPolicy,omitempty"`

	// Metrics configuration for enabling Prometheus metrics collection.
	// When not set, metrics collection is disabled.
	// +optional
	Metrics *MetricsConfig `json:"metrics,omitempty"`

	// Logging configures the log4j2 log levels for the Kafka Connect cluster.
	// When not set, the root logger defaults to INFO level.
	// +optional
	Logging *LoggingConfig `json:"logging,omitempty"`

	// ServiceAnnotations defines custom annotations for the Service
	// +optional
	ServiceAnnotations map[string]string `json:"serviceAnnotations,omitempty"`

	// ServiceAccountAnnotations defines custom annotations for the ServiceAccount
	// +optional
	ServiceAccountAnnotations map[string]string `json:"serviceAccountAnnotations,omitempty"`

	// DeploymentAnnotations defines custom annotations for the Deployment
	// +optional
	DeploymentAnnotations map[string]string `json:"deploymentAnnotations,omitempty"`

	// DeploymentLabels defines custom labels for the Deployment
	// +optional
	DeploymentLabels map[string]string `json:"deploymentLabels,omitempty"`

	// PodAnnotations defines custom annotations for the Pods.
	// Merged with internal annotations; the key managed by the operator (config/hash) is rejected.
	// Mirrored by reservedPodAnnotationKeys in internal/controller/cluster_resources.go.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['config/hash']))",message="the pod annotation is managed by the operator"
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// PodLabels defines custom labels for the Pods.
	// Applied only to the pod template metadata, NOT to the Deployment selector.
	// Merged with internal labels; the keys managed by the operator
	// (app.kubernetes.io/name, app.kubernetes.io/instance) are rejected.
	// Mirrored by reservedPodLabelKeys in internal/controller/cluster_resources.go.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['app.kubernetes.io/name', 'app.kubernetes.io/instance']))",message="the pod label is managed by the operator"
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// TopologySpreadConstraints describes how pods should be spread across topology domains.
	// When not set, no topology spread constraints are applied.
	// If labelSelector is not defined, Kubernetes uses the same selector as the deployment.
	// +optional
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`

	// Affinity defines scheduling constraints for pods including node affinity,
	// pod affinity, and pod anti-affinity.
	// When not set, no affinity constraints are applied.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`

	// Tolerations allow pods to be scheduled on nodes with matching taints.
	// When not set, no tolerations are applied.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// NodeSelector restricts pods to nodes whose labels match all the given key/value pairs.
	// When not set, pods can be scheduled on any node.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// PriorityClassName is the name of the PriorityClass assigned to the pods.
	// The PriorityClass must exist in the cluster.
	// When not set, the default priority of the cluster applies.
	// +optional
	// +kubebuilder:validation:MinLength=1
	PriorityClassName *string `json:"priorityClassName,omitempty"`

	// Resources defines the CPU/memory requests and limits for the Kafka Connect container.
	// When not set, defaults to requests: {cpu: 250m, memory: 1Gi}, limits: {cpu: 1000m, memory: 4Gi}.
	// The value replaces the default entirely rather than merging with it; set resources to {}
	// to remove the default requests and limits.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// StartupProbe overrides the startup probe timing/thresholds for the Kafka Connect container.
	// +optional
	// +kubebuilder:validation:XValidation:rule="!has(self.successThreshold) || self.successThreshold == 1",message="successThreshold must be 1 for startupProbe"
	StartupProbe *ProbeConfig `json:"startupProbe,omitempty"`

	// ReadinessProbe overrides the readiness probe timing/thresholds for the Kafka Connect container.
	// +optional
	// +kubebuilder:validation:XValidation:rule="!has(self.terminationGracePeriodSeconds)",message="terminationGracePeriodSeconds has no effect on readinessProbe"
	ReadinessProbe *ProbeConfig `json:"readinessProbe,omitempty"`

	// LivenessProbe overrides the liveness probe timing/thresholds for the Kafka Connect container.
	// +optional
	// +kubebuilder:validation:XValidation:rule="!has(self.successThreshold) || self.successThreshold == 1",message="successThreshold must be 1 for livenessProbe"
	LivenessProbe *ProbeConfig `json:"livenessProbe,omitempty"`

	// MaxUnavailable specifies the maximum number of pods that can be unavailable
	// during voluntary disruptions. Used in the PodDisruptionBudget.
	// Can be an absolute number (e.g. 1) or a percentage (e.g. "25%").
	// Defaults to 1 when not set.
	// +optional
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`

	// JVMOptions configures the JVM of the Kafka Connect container.
	// When not set, the heap is sized to 75% of the container memory limit.
	// +optional
	JVMOptions *JVMOptions `json:"jvmOptions,omitempty"`

	// Env is a list of extra environment variables for the Kafka Connect container.
	// The variables managed by the operator (CONNECT_REST_ADVERTISED_HOST_NAME, KAFKA_HEAP_OPTS,
	// KAFKA_LOG4J_OPTS, KAFKA_OPTS and CLASSPATH) are rejected. Use jvmOptions for the JVM options,
	// libraries for the classpath and logging for Log4j2.
	// Variables named CONNECT_* can be referenced in connector configs with ${env:NAME}.
	// Mirrored by reservedEnvNames in internal/controller/cluster_resources.go.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:items:XValidation:rule="!(self.name in ['CONNECT_REST_ADVERTISED_HOST_NAME', 'KAFKA_HEAP_OPTS', 'KAFKA_LOG4J_OPTS', 'KAFKA_OPTS', 'CLASSPATH'])",message="the environment variable is managed by the operator"
	Env []corev1.EnvVar `json:"env,omitempty"`
}

// JVMOptions configures the JVM of the Kafka Connect container.
type JVMOptions struct {
	// HeapOpts replaces the KAFKA_HEAP_OPTS environment variable, for example "-Xms2g -Xmx2g".
	// Defaults to "-XX:MaxRAMPercentage=75.0".
	// +optional
	// +kubebuilder:validation:MinLength=1
	HeapOpts *string `json:"heapOpts,omitempty"`

	// ExtraOpts is a list of extra JVM options appended to the KAFKA_OPTS environment variable.
	// They come last on the java command line, so they take precedence over the defaults
	// of the Kafka start scripts. Each option must be a single argument without whitespace.
	// +optional
	// +kubebuilder:validation:items:Pattern=`^\S+$`
	ExtraOpts []string `json:"extraOpts,omitempty"`
}

// Plugin defines a Kafka Connect plugin to be mounted from an OCI image.
type Plugin struct {
	// Name is the identifier for this plugin mount.
	// The plugin will be mounted at /plugins/{name}.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// OCI image reference containing the plugin artifacts.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Pull policy for the OCI image.
	// Defaults to Always if :latest tag is specified, or IfNotPresent otherwise.
	// +optional
	// +kubebuilder:validation:Enum=Always;Never;IfNotPresent
	PullPolicy *corev1.PullPolicy `json:"pullPolicy,omitempty"`
}

// Library defines a shared classpath library to be mounted from an OCI image.
type Library struct {
	// Name is the identifier for this library mount.
	// The library will be mounted at /libraries/{name}.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// OCI image reference containing the library artifacts.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Pull policy for the OCI image.
	// Defaults to Always if :latest tag is specified, or IfNotPresent otherwise.
	// +optional
	// +kubebuilder:validation:Enum=Always;Never;IfNotPresent
	PullPolicy *corev1.PullPolicy `json:"pullPolicy,omitempty"`
}

// ProbeConfig overrides the timing and thresholds of a container probe, mirroring the
// corev1.Probe fields of the same name. The probe mechanism itself is fixed by the operator.
type ProbeConfig struct {
	// InitialDelaySeconds is the number of seconds after the container starts before the probe runs.
	// +optional
	// +kubebuilder:validation:Minimum=0
	InitialDelaySeconds int32 `json:"initialDelaySeconds,omitempty"`

	// TimeoutSeconds is the number of seconds after which the probe times out.
	// When not set, defaults to 5 for startupProbe and livenessProbe, and 3 for readinessProbe.
	// +optional
	// +kubebuilder:validation:Minimum=1
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// PeriodSeconds is how often the probe runs.
	// When not set, defaults to 10 for startupProbe and livenessProbe, and 5 for readinessProbe.
	// +optional
	// +kubebuilder:validation:Minimum=1
	PeriodSeconds int32 `json:"periodSeconds,omitempty"`

	// SuccessThreshold is the minimum consecutive successes for the probe to be considered successful
	// after having failed. Must be 1 for startupProbe and livenessProbe.
	// Defaults to 1 when not set.
	// +optional
	// +kubebuilder:validation:Minimum=1
	SuccessThreshold int32 `json:"successThreshold,omitempty"`

	// FailureThreshold is the number of consecutive failures tolerated before giving up.
	// When not set, defaults to 30 for startupProbe, and 3 for livenessProbe and readinessProbe.
	// +optional
	// +kubebuilder:validation:Minimum=1
	FailureThreshold int32 `json:"failureThreshold,omitempty"`

	// TerminationGracePeriodSeconds is the grace period for the pod to terminate upon probe failure.
	// When not set, the pod's terminationGracePeriodSeconds is used. Has no effect on readinessProbe,
	// since Kubernetes only applies it when a startup or liveness probe failure kills the container.
	// +optional
	// +kubebuilder:validation:Minimum=1
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
}

// SecretMount defines a Kubernetes Secret to mount into Kafka Connect pods.
type SecretMount struct {
	// Name is the identifier for this secret mount.
	// The secret will be mounted at /secrets/{name}.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// SecretRef is a reference to a Kubernetes Secret in the same namespace.
	SecretRef corev1.LocalObjectReference `json:"secretRef"`
}

// ConfigProvider defines an additional Kafka config provider.
type ConfigProvider struct {
	// Name is the provider name used in config references like ${name:path:key}.
	// The names env and file are reserved for the operator-managed providers.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern="^[a-zA-Z0-9_-]+$"
	Name string `json:"name"`

	// Class is the fully qualified name of the ConfigProvider implementation,
	// e.g. org.apache.kafka.common.config.provider.DirectoryConfigProvider.
	// +kubebuilder:validation:MinLength=1
	Class string `json:"class"`

	// Params are passed to the provider as config.providers.{name}.param.{key}.
	// +optional
	Params map[string]string `json:"params,omitempty"`
}

// NetworkPolicyConfig defines the NetworkPolicy configuration
type NetworkPolicyConfig struct {
	// Enabled controls whether NetworkPolicies should be created
	// Default: true
	// +optional
	// +kubebuilder:default:=true
	Enabled *bool `json:"enabled,omitempty"`
}

// MetricsConfig defines the metrics configuration for the Kafka Connect cluster.
type MetricsConfig struct {
	// JMXExporter configures Prometheus metrics using the JMX Exporter Java agent.
	// +optional
	JMXExporter *JMXExporterConfig `json:"jmxExporter,omitempty"`
	// Future: StrimziReporter *StrimziReporterConfig `json:"strimziReporter,omitempty"`
}

// JMXExporterConfig configures the Prometheus JMX Exporter Java agent.
type JMXExporterConfig struct {
	// Image is the OCI image containing the JMX Exporter Java agent JAR.
	// +optional
	// +kubebuilder:default="ghcr.io/b1zzu/kafka-connect-library/jmx-exporter:1.7.0"
	Image *string `json:"image,omitempty"`

	// Pull policy for the JMX Exporter image.
	// +optional
	// +kubebuilder:validation:Enum=Always;Never;IfNotPresent
	PullPolicy *corev1.PullPolicy `json:"pullPolicy,omitempty"`

	// Config is a custom JMX Exporter YAML configuration. When unset, the
	// operator's built-in default configuration is used.
	// +optional
	Config *string `json:"config,omitempty"`
}

// LoggingConfig defines the log4j2 logging configuration for the Kafka Connect cluster.
type LoggingConfig struct {
	// Level sets the root logger log level.
	// Defaults to INFO when not set.
	// +optional
	// +kubebuilder:default="INFO"
	// +kubebuilder:validation:Enum=OFF;FATAL;ERROR;WARN;INFO;DEBUG;TRACE;ALL
	Level *string `json:"level,omitempty"`

	// Loggers is a list of logger level overrides for specific logger names.
	// +optional
	// +listType=map
	// +listMapKey=name
	Loggers []LoggingLoggerConfig `json:"loggers,omitempty"`

	// Log4jJsonLayout configures the Log4j JSON Template Layout library
	// used for structured JSON logging output.
	// +optional
	Log4jJsonLayout *Log4jJsonLayoutConfig `json:"log4jJsonLayout,omitempty"`
}

// Log4jJsonLayoutConfig configures the Log4j JSON Template Layout library.
type Log4jJsonLayoutConfig struct {
	// Image is the OCI image containing the Log4j JSON Template Layout JAR.
	// +optional
	// +kubebuilder:default="ghcr.io/b1zzu/kafka-connect-library/log4j-layout-template-json:2.26.1"
	Image *string `json:"image,omitempty"`

	// Pull policy for the Log4j JSON Template Layout image.
	// +optional
	// +kubebuilder:validation:Enum=Always;Never;IfNotPresent
	PullPolicy *corev1.PullPolicy `json:"pullPolicy,omitempty"`
}

// LoggingLoggerConfig defines a log level override for a specific logger.
type LoggingLoggerConfig struct {
	// Name is the log4j2 logger name (e.g., "org.apache.kafka.connect").
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// Level sets the log level for this logger.
	// +kubebuilder:validation:Enum=OFF;FATAL;ERROR;WARN;INFO;DEBUG;TRACE;ALL
	Level string `json:"level"`
}

// ClusterStatus defines the observed state of Cluster.
type ClusterStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// For Kubernetes API conventions, see:
	// https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md#typical-status-properties

	// conditions represent the current state of the Cluster resource.
	// Each condition has a unique type and reflects the status of a specific aspect of the resource.
	//
	// Standard condition types include:
	// - "Available": the resource is fully functional
	// - "Progressing": the resource is being created or updated
	// - "Degraded": the resource failed to reach or maintain its desired state
	//
	// The status of each condition is one of True, False, or Unknown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// The hash of the Cluster ConfigMap app
	// If no config is applied yet, this will be null.
	// +optional
	ConfigHash *string `json:"configHash,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// Cluster is the Schema for the clusters API
type Cluster struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Cluster
	// +required
	Spec ClusterSpec `json:"spec"`

	// status defines the observed state of Cluster
	// +optional
	Status ClusterStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ClusterList contains a list of Cluster
type ClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Cluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Cluster{}, &ClusterList{})
		return nil
	})
}
