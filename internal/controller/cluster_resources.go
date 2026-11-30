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

package controller

import (
	_ "embed"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	kcv1alpha1 "github.com/b1zzu/kafka-connect-operator/api/v1alpha1"
	"github.com/b1zzu/kafka-connect-operator/pkg/applycfg"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"
	appsv1ac "k8s.io/client-go/applyconfigurations/apps/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	netv1ac "k8s.io/client-go/applyconfigurations/networking/v1"
	policyv1ac "k8s.io/client-go/applyconfigurations/policy/v1"
)

//go:embed assets/kafka_connect_default_jmx_exporter_config.yml
var defaultJMXExporterConfig string

var lineBreakEscaper = strings.NewReplacer("\n", `\n`, "\r", `\r`)

func marshalProperties(props map[string]string) string {
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	b := &strings.Builder{}
	for _, k := range keys {
		fmt.Fprintf(b, "%s=%s\n", lineBreakEscaper.Replace(k), lineBreakEscaper.Replace(props[k]))
	}
	return b.String()
}

func log4jJsonLayoutEnabled(cluster *kcv1alpha1.Cluster) bool {
	return cluster.Spec.Logging != nil && cluster.Spec.Logging.Log4jJsonLayout != nil
}

func log4j2ConfigForCluster(cluster *kcv1alpha1.Cluster) map[string]string {
	rootLevel := "INFO"
	if cluster.Spec.Logging != nil && cluster.Spec.Logging.Level != nil {
		rootLevel = *cluster.Spec.Logging.Level
	}

	props := map[string]string{
		"monitorInterval":              "30",
		"appender.0.type":              "Console",
		"appender.0.name":              "CONSOLE",
		"appender.0.direct":            "true", //nolint:goconst
		"rootLogger.level":             rootLevel,
		"rootLogger.appenderRef.0.ref": "CONSOLE",
	}

	if log4jJsonLayoutEnabled(cluster) {
		props["appender.0.layout.type"] = "JsonTemplateLayout"
	} else {
		props["appender.0.layout.type"] = "PatternLayout"
		props["appender.0.layout.pattern"] = "[%d] %p %m (%c:%L)%n"
	}

	if cluster.Spec.Logging != nil {
		for i, l := range cluster.Spec.Logging.Loggers {
			key := strconv.Itoa(i)
			props["logger."+key+".name"] = l.Name
			props["logger."+key+".level"] = l.Level
		}
	}

	return props
}

// reservedEnvNames are the Env names managed by the operator. Mirrored by the
// CEL validation on ClusterSpec.Env in api/v1alpha1/cluster_types.go.
var reservedEnvNames = []string{
	"CONNECT_REST_ADVERTISED_HOST_NAME",
	"KAFKA_HEAP_OPTS",
	"KAFKA_LOG4J_OPTS",
	"KAFKA_OPTS",
	"CLASSPATH",
}

// reservedConfigKeys are the Config keys always managed by the operator (not
// counting the dynamic config.providers.* namespace, checked separately, or
// plugin.path, reserved only once spec.plugins or spec.additionalPluginPaths
// is set). Mirrored by the CEL validation on ClusterSpec.Config in
// api/v1alpha1/cluster_types.go.
var reservedConfigKeys = []string{
	"listeners",
	"rest.advertised.host.name",
	"rest.advertised.listener",
	"rest.advertised.port",
	"rest.extension.classes",
	"config.providers.env.class",
	"config.providers.env.param.allowlist.pattern",
	"config.providers.file.class",
}

// reservedPodLabelKeys are the PodLabels keys managed by the operator.
// Mirrored by the CEL validation on ClusterSpec.PodLabels in
// api/v1alpha1/cluster_types.go.
var reservedPodLabelKeys = []string{
	"app.kubernetes.io/name", //nolint:goconst
	"app.kubernetes.io/instance",
}

// reservedPodAnnotationKeys are the PodAnnotations keys managed by the
// operator. Mirrored by the CEL validation on ClusterSpec.PodAnnotations in
// api/v1alpha1/cluster_types.go.
var reservedPodAnnotationKeys = []string{
	"config/hash",
}

// mergeReservedKeys merges user into managed, with managed's keys taking
// precedence, rejecting the merge if user already sets one of managed's keys.
// field is the spec field name used in the returned error.
func mergeReservedKeys(field string, user, managed map[string]string) (map[string]string, error) {
	var conflicts []string
	for key := range user {
		if _, exists := managed[key]; exists {
			conflicts = append(conflicts, key)
		}
	}
	if len(conflicts) > 0 {
		slices.Sort(conflicts)
		return nil, fmt.Errorf("%s contains operator-managed keys that cannot be overridden: %s", field, strings.Join(conflicts, ", "))
	}

	merged := make(map[string]string, len(user)+len(managed))
	maps.Copy(merged, user)
	maps.Copy(merged, managed)
	return merged, nil
}

// checkReservedEnvNames reports an error if env contains a name managed by
// the operator. Mirrored by the CEL validation on ClusterSpec.Env in
// api/v1alpha1/cluster_types.go.
func checkReservedEnvNames(env []corev1.EnvVar) error {
	var conflicts []string
	for _, e := range env {
		if slices.Contains(reservedEnvNames, e.Name) {
			conflicts = append(conflicts, e.Name)
		}
	}
	if len(conflicts) == 0 {
		return nil
	}
	slices.Sort(conflicts)
	return fmt.Errorf("spec.env contains operator-managed keys that cannot be overridden: %s", strings.Join(conflicts, ", "))
}

// envVarsForCluster builds the Kafka Connect container's env vars: the
// operator-managed entries followed by cluster.Spec.Env.
func envVarsForCluster(cluster *kcv1alpha1.Cluster, jsonLayoutEnabled bool) ([]*corev1ac.EnvVarApplyConfiguration, error) {
	heapOpts := "-XX:MaxRAMPercentage=75.0"
	var extraJVMOpts []string
	if cluster.Spec.JVMOptions != nil {
		if cluster.Spec.JVMOptions.HeapOpts != nil {
			heapOpts = *cluster.Spec.JVMOptions.HeapOpts
		}
		extraJVMOpts = cluster.Spec.JVMOptions.ExtraOpts
	}

	envVars := []*corev1ac.EnvVarApplyConfiguration{
		corev1ac.EnvVar().
			WithName("CONNECT_REST_ADVERTISED_HOST_NAME").
			WithValueFrom(corev1ac.EnvVarSource().WithFieldRef(corev1ac.ObjectFieldSelector().WithFieldPath("status.podIP"))),
		corev1ac.EnvVar().
			WithName("KAFKA_HEAP_OPTS").
			WithValue(heapOpts),
		corev1ac.EnvVar().
			WithName("KAFKA_LOG4J_OPTS").
			WithValue("-Dlog4j2.configurationFile=/config/connect-log4j2.properties"),
	}
	var kafkaOpts []string
	if cluster.Spec.Metrics != nil && cluster.Spec.Metrics.JMXExporter != nil {
		kafkaOpts = append(kafkaOpts, "-javaagent:/opt/jmx-exporter/jmx_prometheus_javaagent.jar=9404:/config/jmx-exporter-config.yaml")
	}
	kafkaOpts = append(kafkaOpts, extraJVMOpts...)
	if len(kafkaOpts) > 0 {
		envVars = append(envVars, corev1ac.EnvVar().
			WithName("KAFKA_OPTS").
			WithValue(strings.Join(kafkaOpts, " ")))
	}
	classpathEntries := make([]string, 0, 1+len(cluster.Spec.Libraries))
	if jsonLayoutEnabled {
		classpathEntries = append(classpathEntries, "/opt/log4j-layout-template-json/*")
	}
	for _, library := range cluster.Spec.Libraries {
		classpathEntries = append(classpathEntries, fmt.Sprintf("/libraries/%s/*", library.Name))
	}
	if len(classpathEntries) > 0 {
		envVars = append(envVars, corev1ac.EnvVar().
			WithName("CLASSPATH").
			WithValue(strings.Join(classpathEntries, ":")))
	}

	if err := checkReservedEnvNames(cluster.Spec.Env); err != nil {
		return nil, err
	}
	envVars = append(envVars, applycfg.EnvVars(cluster.Spec.Env)...)

	return envVars, nil
}

// deploymentForCluster builds the Deployment apply configuration for cluster.
func deploymentForCluster(cluster *kcv1alpha1.Cluster) (*appsv1ac.DeploymentApplyConfiguration, error) {
	image := "docker.io/apache/kafka:4.4.0"
	if cluster.Spec.Image != nil {
		image = *cluster.Spec.Image
	}

	// Build plugin volumes and volume mounts from OCI image references
	pluginVolumes := make([]*corev1ac.VolumeApplyConfiguration, 0, len(cluster.Spec.Plugins))
	pluginMounts := make([]*corev1ac.VolumeMountApplyConfiguration, 0, len(cluster.Spec.Plugins))
	for _, plugin := range cluster.Spec.Plugins {
		volName := fmt.Sprintf("plugin-%s", plugin.Name)
		mountPath := fmt.Sprintf("/plugins/%s", plugin.Name)

		imgVolSrc := corev1ac.ImageVolumeSource().WithReference(plugin.Image)
		if plugin.PullPolicy != nil {
			imgVolSrc = imgVolSrc.WithPullPolicy(*plugin.PullPolicy)
		}

		pluginVolumes = append(pluginVolumes, corev1ac.Volume().
			WithName(volName).
			WithImage(imgVolSrc))
		pluginMounts = append(pluginMounts, corev1ac.VolumeMount().
			WithName(volName).
			WithMountPath(mountPath).
			WithReadOnly(true))
	}

	// Build library volumes and volume mounts from OCI image references
	libraryVolumes := make([]*corev1ac.VolumeApplyConfiguration, 0, len(cluster.Spec.Libraries))
	libraryMounts := make([]*corev1ac.VolumeMountApplyConfiguration, 0, len(cluster.Spec.Libraries))
	for _, library := range cluster.Spec.Libraries {
		volName := fmt.Sprintf("library-%s", library.Name)
		mountPath := fmt.Sprintf("/libraries/%s", library.Name)

		imgVolSrc := corev1ac.ImageVolumeSource().WithReference(library.Image)
		if library.PullPolicy != nil {
			imgVolSrc = imgVolSrc.WithPullPolicy(*library.PullPolicy)
		}

		libraryVolumes = append(libraryVolumes, corev1ac.Volume().
			WithName(volName).
			WithImage(imgVolSrc))
		libraryMounts = append(libraryMounts, corev1ac.VolumeMount().
			WithName(volName).
			WithMountPath(mountPath).
			WithReadOnly(true))
	}

	// Build secret volumes and volume mounts
	secretVolumes := make([]*corev1ac.VolumeApplyConfiguration, 0, len(cluster.Spec.Secrets))
	secretMounts := make([]*corev1ac.VolumeMountApplyConfiguration, 0, len(cluster.Spec.Secrets))
	for i, secret := range cluster.Spec.Secrets {
		volName := fmt.Sprintf("secret-%d", i)
		mountPath := fmt.Sprintf("/secrets/%s", secret.Name)

		secretVolumes = append(secretVolumes, corev1ac.Volume().
			WithName(volName).
			WithSecret(corev1ac.SecretVolumeSource().
				WithSecretName(secret.SecretRef.Name)))
		secretMounts = append(secretMounts, corev1ac.VolumeMount().
			WithName(volName).
			WithMountPath(mountPath).
			WithReadOnly(true))
	}

	// Build log4j-layout-template-json volume and mount (only when log4jJsonLayout is enabled)
	jsonLayoutEnabled := log4jJsonLayoutEnabled(cluster)
	var log4jLayoutVolume *corev1ac.VolumeApplyConfiguration
	var log4jLayoutMount *corev1ac.VolumeMountApplyConfiguration
	if jsonLayoutEnabled {
		log4jLayoutImage := "ghcr.io/b1zzu/kafka-connect-library/log4j-layout-template-json:2.26.1"
		if cluster.Spec.Logging.Log4jJsonLayout.Image != nil {
			log4jLayoutImage = *cluster.Spec.Logging.Log4jJsonLayout.Image
		}

		imgVolSrc := corev1ac.ImageVolumeSource().WithReference(log4jLayoutImage)
		if cluster.Spec.Logging.Log4jJsonLayout.PullPolicy != nil {
			imgVolSrc = imgVolSrc.WithPullPolicy(*cluster.Spec.Logging.Log4jJsonLayout.PullPolicy)
		}

		log4jLayoutVolume = corev1ac.Volume().
			WithName("log4j-layout-template-json").
			WithImage(imgVolSrc)
		log4jLayoutMount = corev1ac.VolumeMount().
			WithName("log4j-layout-template-json").
			WithMountPath("/opt/log4j-layout-template-json").
			WithReadOnly(true)
	}

	// Build JMX exporter volume and mount (conditional)
	var jmxVolumes []*corev1ac.VolumeApplyConfiguration
	var jmxMounts []*corev1ac.VolumeMountApplyConfiguration
	if cluster.Spec.Metrics != nil && cluster.Spec.Metrics.JMXExporter != nil {
		jmxImage := "ghcr.io/b1zzu/kafka-connect-library/jmx-exporter:1.7.0"
		if cluster.Spec.Metrics.JMXExporter.Image != nil {
			jmxImage = *cluster.Spec.Metrics.JMXExporter.Image
		}

		imgVolSrc := corev1ac.ImageVolumeSource().WithReference(jmxImage)
		if cluster.Spec.Metrics.JMXExporter.PullPolicy != nil {
			imgVolSrc = imgVolSrc.WithPullPolicy(*cluster.Spec.Metrics.JMXExporter.PullPolicy)
		}

		jmxVolumes = append(jmxVolumes, corev1ac.Volume().
			WithName("jmx-exporter").
			WithImage(imgVolSrc))
		jmxMounts = append(jmxMounts, corev1ac.VolumeMount().
			WithName("jmx-exporter").
			WithMountPath("/opt/jmx-exporter").
			WithReadOnly(true))
	}

	labels := selectorLabelsForCluster(cluster)

	podLabels, err := mergeReservedKeys("spec.podLabels", cluster.Spec.PodLabels, labels)
	if err != nil {
		return nil, err
	}

	configHash := ""
	if cluster.Status.ConfigHash != nil {
		configHash = *cluster.Status.ConfigHash
	}

	podAnnotations, err := mergeReservedKeys("spec.podAnnotations", cluster.Spec.PodAnnotations, map[string]string{"config/hash": configHash})
	if err != nil {
		return nil, err
	}

	deploymentAnnotation := cluster.Spec.DeploymentAnnotations
	deploymentLabels := cluster.Spec.DeploymentLabels

	var replicas int32 = 1
	if cluster.Spec.Replicas != nil {
		replicas = *cluster.Spec.Replicas
	}

	name := cluster.Name

	volumes := []*corev1ac.VolumeApplyConfiguration{
		corev1ac.Volume().
			WithName("config").
			WithConfigMap(corev1ac.ConfigMapVolumeSource().
				WithName(configMapNameForCluster(cluster))),
	}
	if jsonLayoutEnabled {
		volumes = append(volumes, log4jLayoutVolume)
	}
	volumes = append(volumes,
		corev1ac.Volume().
			WithName("logs").
			WithEmptyDir(corev1ac.EmptyDirVolumeSource()))
	volumes = append(volumes, pluginVolumes...)
	volumes = append(volumes, libraryVolumes...)
	volumes = append(volumes, secretVolumes...)
	volumes = append(volumes, jmxVolumes...)

	volumeMounts := []*corev1ac.VolumeMountApplyConfiguration{
		corev1ac.VolumeMount().
			WithName("config").
			WithMountPath("/config").
			WithReadOnly(true),
	}
	if jsonLayoutEnabled {
		volumeMounts = append(volumeMounts, log4jLayoutMount)
	}
	volumeMounts = append(volumeMounts,
		corev1ac.VolumeMount().
			WithName("logs").
			WithMountPath("/opt/kafka/logs"))
	volumeMounts = append(volumeMounts, pluginMounts...)
	volumeMounts = append(volumeMounts, libraryMounts...)
	volumeMounts = append(volumeMounts, secretMounts...)
	volumeMounts = append(volumeMounts, jmxMounts...)

	envVars, err := envVarsForCluster(cluster, jsonLayoutEnabled)
	if err != nil {
		return nil, err
	}

	// Build ports
	ports := []*corev1ac.ContainerPortApplyConfiguration{
		corev1ac.ContainerPort().
			WithContainerPort(8083).
			WithName("http"),
	}
	if cluster.Spec.Metrics != nil && cluster.Spec.Metrics.JMXExporter != nil {
		ports = append(ports, corev1ac.ContainerPort().
			WithContainerPort(9404).
			WithName("metrics"))
	}

	// Build resource requirements
	resources := &corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("250m"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1000m"),
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		},
	}
	if cluster.Spec.Resources != nil {
		resources = cluster.Spec.Resources
	}

	startupProbe, livenessProbe, readinessProbe := probesForCluster(cluster)

	podSpec := corev1ac.PodSpec().
		WithServiceAccountName(serviceAccountNameForCluster(cluster)).
		WithImagePullSecrets(applycfg.LocalObjectReferences(cluster.Spec.ImagePullSecrets)...).
		WithSecurityContext(corev1ac.PodSecurityContext().
			WithRunAsNonRoot(true)).
		WithContainers(corev1ac.Container().
			WithName("kafka-connect").
			WithImage(image).
			WithImagePullPolicy(corev1.PullIfNotPresent).
			WithCommand("/opt/kafka/bin/connect-distributed.sh", "/config/connect.properties").
			WithEnv(envVars...).
			WithPorts(ports...).
			WithResources(applycfg.ResourceRequirements(resources)).
			WithStartupProbe(startupProbe).
			WithLivenessProbe(livenessProbe).
			WithReadinessProbe(readinessProbe).
			WithVolumeMounts(volumeMounts...).
			WithSecurityContext(corev1ac.SecurityContext().
				WithRunAsNonRoot(true).
				WithRunAsUser(65534).
				WithAllowPrivilegeEscalation(false).
				WithCapabilities(corev1ac.Capabilities().WithDrop("ALL"))),
		).
		WithVolumes(volumes...).
		WithTopologySpreadConstraints(applycfg.TopologySpreadConstraints(cluster.Spec.TopologySpreadConstraints)...).
		WithTolerations(applycfg.Tolerations(cluster.Spec.Tolerations)...).
		WithAffinity(applycfg.Affinity(cluster.Spec.Affinity)).
		WithNodeSelector(cluster.Spec.NodeSelector)
	if cluster.Spec.PriorityClassName != nil {
		podSpec.WithPriorityClassName(*cluster.Spec.PriorityClassName)
	}

	return appsv1ac.Deployment(name, cluster.Namespace).
		WithOwnerReferences(ownerReferenceForCluster(cluster)).
		WithAnnotations(deploymentAnnotation).
		WithLabels(deploymentLabels).
		WithSpec(appsv1ac.DeploymentSpec().
			WithReplicas(replicas).
			WithSelector(metav1ac.LabelSelector().WithMatchLabels(labels)).
			WithTemplate(corev1ac.PodTemplateSpec().
				WithLabels(podLabels).
				WithAnnotations(podAnnotations).
				WithSpec(podSpec),
			),
		), nil
}

func probesForCluster(cluster *kcv1alpha1.Cluster) (startup, liveness, readiness *corev1ac.ProbeApplyConfiguration) {
	startup = corev1ac.Probe().
		WithHTTPGet(corev1ac.HTTPGetAction().
			WithPath("/health").
			WithPort(intstr.FromString("http"))).
		WithPeriodSeconds(10).
		WithTimeoutSeconds(5).
		WithFailureThreshold(30)

	liveness = corev1ac.Probe().
		WithHTTPGet(corev1ac.HTTPGetAction().
			WithPath("/health").
			WithPort(intstr.FromString("http"))).
		WithPeriodSeconds(10).
		WithTimeoutSeconds(5).
		WithFailureThreshold(3)

	readiness = corev1ac.Probe().
		WithHTTPGet(corev1ac.HTTPGetAction().
			WithPath("/health").
			WithPort(intstr.FromString("http"))).
		WithPeriodSeconds(5).
		WithTimeoutSeconds(3).
		WithFailureThreshold(3)

	setProbeConfig(startup, cluster.Spec.StartupProbe)
	setProbeConfig(liveness, cluster.Spec.LivenessProbe)
	setProbeConfig(readiness, cluster.Spec.ReadinessProbe)

	return startup, liveness, readiness
}

// setProbeConfig copies config into probe.
//
// Accepted risk: unlike Config/Env/annotations/labels, successThreshold and
// terminationGracePeriodSeconds are only validated by the CEL rules on
// Cluster.Spec.StartupProbe/ReadinessProbe, with no runtime check here. If a rule is
// bypassed, the API server rejects the Deployment apply (successThreshold) or the value
// is silently ignored by Kubernetes on the readiness probe (terminationGracePeriodSeconds),
// instead of the Cluster being parked with a UserError condition.
func setProbeConfig(probe *corev1ac.ProbeApplyConfiguration, config *kcv1alpha1.ProbeConfig) {
	if config == nil {
		return
	}
	if config.InitialDelaySeconds != 0 {
		probe.WithInitialDelaySeconds(config.InitialDelaySeconds)
	}
	if config.TimeoutSeconds != 0 {
		probe.WithTimeoutSeconds(config.TimeoutSeconds)
	}
	if config.PeriodSeconds != 0 {
		probe.WithPeriodSeconds(config.PeriodSeconds)
	}
	if config.SuccessThreshold != 0 {
		probe.WithSuccessThreshold(config.SuccessThreshold)
	}
	if config.FailureThreshold != 0 {
		probe.WithFailureThreshold(config.FailureThreshold)
	}
	if config.TerminationGracePeriodSeconds != nil {
		probe.WithTerminationGracePeriodSeconds(*config.TerminationGracePeriodSeconds)
	}
}

func kafkaConnectConfigsForCluster(cluster *kcv1alpha1.Cluster) (map[string]string, error) {
	// Operator-managed configs: single source of truth
	managedConfigs := map[string]string{
		"listeners":                                    "http://:8083", //nolint:goconst
		"rest.advertised.host.name":                    "${env:CONNECT_REST_ADVERTISED_HOST_NAME}",
		"rest.advertised.listener":                     "http",
		"rest.advertised.port":                         "8083",
		"rest.extension.classes":                       "", // cluster is secured using network policies
		"config.providers.env.class":                   "org.apache.kafka.common.config.provider.EnvVarConfigProvider",
		"config.providers.env.param.allowlist.pattern": "^CONNECT_.*",
		"config.providers.file.class":                  "org.apache.kafka.common.config.provider.FileConfigProvider",
	}

	providerConfigs, err := configProviderConfigsForCluster(cluster)
	if err != nil {
		return nil, err
	}
	maps.Copy(managedConfigs, providerConfigs)

	// Auto-configure plugin.path when plugins or additional plugin paths are present
	paths := make([]string, 0, len(cluster.Spec.Plugins)+len(cluster.Spec.AdditionalPluginPaths))
	for _, plugin := range cluster.Spec.Plugins {
		paths = append(paths, fmt.Sprintf("/plugins/%s", plugin.Name))
	}
	paths = append(paths, cluster.Spec.AdditionalPluginPaths...)
	if len(paths) > 0 {
		managedConfigs["plugin.path"] = strings.Join(paths, ",")
	}

	// Check for conflicts between user config and operator-managed keys
	var conflicts []string
	for key := range cluster.Spec.Config {
		if _, exists := managedConfigs[key]; exists || isConfigProvidersKey(key) {
			conflicts = append(conflicts, key)
		}
	}
	if len(conflicts) > 0 {
		slices.Sort(conflicts)
		return nil, fmt.Errorf("spec.config contains operator-managed keys that cannot be overridden: %s", strings.Join(conflicts, ", "))
	}

	// Merge: copy user configs, then apply managed configs
	configs := make(map[string]string, len(cluster.Spec.Config)+len(managedConfigs))
	maps.Copy(configs, cluster.Spec.Config)
	maps.Copy(configs, managedConfigs)

	return configs, nil
}

// configProviderConfigsForCluster returns config.providers and the configs of
// the providers in spec.configProviders, appended after the operator-managed
// env and file providers.
func configProviderConfigsForCluster(cluster *kcv1alpha1.Cluster) (map[string]string, error) {
	names := []string{"env", "file"}
	configs := map[string]string{}
	for _, provider := range cluster.Spec.ConfigProviders {
		if slices.Contains(names, provider.Name) {
			return nil, fmt.Errorf("spec.configProviders contains a reserved or duplicate name: %s", provider.Name)
		}
		names = append(names, provider.Name)

		prefix := "config.providers." + provider.Name
		configs[prefix+".class"] = provider.Class
		for key, value := range provider.Params {
			configs[prefix+".param."+key] = value
		}
	}
	configs["config.providers"] = strings.Join(names, ",")
	return configs, nil
}

// isConfigProvidersKey reports whether key configures config providers, which
// are owned by the operator and set through spec.configProviders.
func isConfigProvidersKey(key string) bool {
	return key == "config.providers" || strings.HasPrefix(key, "config.providers.")
}

func configMapNameForCluster(cluster *kcv1alpha1.Cluster) string {
	return fmt.Sprintf("%s-config", cluster.Name)
}

func configMapForCluster(cluster *kcv1alpha1.Cluster) (*corev1ac.ConfigMapApplyConfiguration, error) {
	configs, err := kafkaConnectConfigsForCluster(cluster)
	if err != nil {
		return nil, err
	}

	data := map[string]string{
		"connect.properties":        marshalProperties(configs), //nolint:goconst
		"connect-log4j2.properties": marshalProperties(log4j2ConfigForCluster(cluster)),
	}
	if cluster.Spec.Metrics != nil && cluster.Spec.Metrics.JMXExporter != nil {
		if cluster.Spec.Metrics.JMXExporter.Config != nil {
			data["jmx-exporter-config.yaml"] = *cluster.Spec.Metrics.JMXExporter.Config
		} else {
			data["jmx-exporter-config.yaml"] = defaultJMXExporterConfig
		}
	}

	name := configMapNameForCluster(cluster)
	return corev1ac.ConfigMap(name, cluster.Namespace).
		WithData(data).
		WithOwnerReferences(ownerReferenceForCluster(cluster)), nil
}

func serviceForCluster(cluster *kcv1alpha1.Cluster) *corev1ac.ServiceApplyConfiguration {
	labels := selectorLabelsForCluster(cluster)

	name := cluster.Name

	serviceAnnotations := cluster.Spec.ServiceAnnotations

	return corev1ac.Service(name, cluster.Namespace).
		WithAnnotations(serviceAnnotations).
		WithSpec(corev1ac.ServiceSpec().
			WithSelector(labels).
			WithPorts(corev1ac.ServicePort().
				WithProtocol(corev1.ProtocolTCP).
				WithPort(8083).
				WithTargetPort(intstr.FromString("http"))))
}

func networkPolicyForCluster(cluster *kcv1alpha1.Cluster, operatorNamespace string) *netv1ac.NetworkPolicyApplyConfiguration {
	podLabels := selectorLabelsForCluster(cluster)

	operatorPodLabels := map[string]string{
		"control-plane":          "controller-manager",
		"app.kubernetes.io/name": "kafka-connect-operator", //nolint:goconst
	}

	operatorNamespaceLabels := map[string]string{
		"kubernetes.io/metadata.name": operatorNamespace,
	}

	name := cluster.Name

	ingressRules := []*netv1ac.NetworkPolicyIngressRuleApplyConfiguration{
		// Rule 1: Allow operator access
		netv1ac.NetworkPolicyIngressRule().
			WithFrom(
				netv1ac.NetworkPolicyPeer().
					WithNamespaceSelector(metav1ac.LabelSelector().WithMatchLabels(operatorNamespaceLabels)).
					WithPodSelector(metav1ac.LabelSelector().WithMatchLabels(operatorPodLabels)),
			).
			WithPorts(
				netv1ac.NetworkPolicyPort().
					WithProtocol(corev1.ProtocolTCP).
					WithPort(intstr.FromInt(8083)),
			),
		// Rule 2: Allow inter-pod communication (distributed mode)
		netv1ac.NetworkPolicyIngressRule().
			WithFrom(
				netv1ac.NetworkPolicyPeer().
					WithPodSelector(metav1ac.LabelSelector().WithMatchLabels(podLabels)),
			).
			WithPorts(
				netv1ac.NetworkPolicyPort().
					WithProtocol(corev1.ProtocolTCP).
					WithPort(intstr.FromInt(8083)),
			),
	}

	// Rule 3: Allow Prometheus scraping on metrics port (open to all)
	if cluster.Spec.Metrics != nil && cluster.Spec.Metrics.JMXExporter != nil {
		ingressRules = append(ingressRules, netv1ac.NetworkPolicyIngressRule().
			WithPorts(
				netv1ac.NetworkPolicyPort().
					WithProtocol(corev1.ProtocolTCP).
					WithPort(intstr.FromInt(9404)),
			))
	}

	return netv1ac.NetworkPolicy(name, cluster.Namespace).
		WithOwnerReferences(ownerReferenceForCluster(cluster)).
		WithSpec(netv1ac.NetworkPolicySpec().
			WithPodSelector(metav1ac.LabelSelector().WithMatchLabels(podLabels)).
			WithPolicyTypes("Ingress").
			WithIngress(ingressRules...),
		)
}

func serviceAccountNameForCluster(cluster *kcv1alpha1.Cluster) string {
	return cluster.Name
}

func serviceAccountForCluster(cluster *kcv1alpha1.Cluster) *corev1ac.ServiceAccountApplyConfiguration {
	name := serviceAccountNameForCluster(cluster)

	serviceAccountAnnotations := cluster.Spec.ServiceAccountAnnotations

	return corev1ac.ServiceAccount(name, cluster.Namespace).
		WithAnnotations(serviceAccountAnnotations).
		WithOwnerReferences(ownerReferenceForCluster(cluster))
}

func podDisruptionBudgetForCluster(cluster *kcv1alpha1.Cluster) *policyv1ac.PodDisruptionBudgetApplyConfiguration {
	labels := selectorLabelsForCluster(cluster)

	maxUnavailable := intstr.FromInt(1)
	if cluster.Spec.MaxUnavailable != nil {
		maxUnavailable = *cluster.Spec.MaxUnavailable
	}

	name := cluster.Name

	return policyv1ac.PodDisruptionBudget(name, cluster.Namespace).
		WithOwnerReferences(ownerReferenceForCluster(cluster)).
		WithSpec(policyv1ac.PodDisruptionBudgetSpec().
			WithMaxUnavailable(maxUnavailable).
			WithSelector(metav1ac.LabelSelector().WithMatchLabels(labels)))
}

func selectorLabelsForCluster(cluster *kcv1alpha1.Cluster) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":     "kafka-connect", //nolint:goconst
		"app.kubernetes.io/instance": cluster.Name,
	}
}

func ownerReferenceForCluster(cluster *kcv1alpha1.Cluster) *metav1ac.OwnerReferenceApplyConfiguration {
	return metav1ac.OwnerReference().
		WithAPIVersion(cluster.GetObjectKind().GroupVersionKind().GroupVersion().String()).
		WithKind(cluster.GetObjectKind().GroupVersionKind().Kind).
		WithName(cluster.GetName()).
		WithUID(cluster.GetUID()).
		WithBlockOwnerDeletion(true).
		WithController(true)
}
