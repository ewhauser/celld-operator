package controller

import (
	"fmt"
	"maps"
	"net/url"
	"strconv"
	"time"

	fleet "github.com/ewhauser/celld-operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	FleetLabel = "celld.eric.dev/fleet-uid"
	Finalizer  = "celld.eric.dev/lifecycle-protection"
)

type Options struct {
	OperatorNamespace string
	// OperatorServiceAccount is the operator's ServiceAccount, the mesh identity
	// a fleet's AuthorizationPolicy admits for /state reads. Empty selects
	// DefaultOperatorServiceAccount.
	OperatorServiceAccount string

	// MemberReplacementDelay is how long one PersistentFleet member may stay
	// down, while every other member is ready, before the operator replaces it
	// with a fresh disk. Zero selects DefaultMemberReplacementDelay.
	MemberReplacementDelay time.Duration

	// Explicit test-only configuration; never inferred from kubeconfig or AWS environment.
	LocalTest bool
	// LocalRWOP requests ReadWriteOncePod claims in local test mode, served by the
	// per-node hostpath CSI driver, so the shipped access mode is exercised on kind.
	// Ignored unless LocalTest is set. It is not EBS or attachment qualification.
	LocalRWOP bool
}

// localCSIDriver is the kubernetes-csi hostpath driver the harness deploys per node.
const localCSIDriver = "hostpath.csi.k8s.io"

func labels(f *fleet.CelldFleet) map[string]string {
	return map[string]string{FleetLabel: string(f.UID)}
}
func selector(f *fleet.CelldFleet) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: labels(f)}
}
func metadata(f *fleet.CelldFleet, name string) metav1.ObjectMeta {
	// No owner reference: foreground CR deletion must not cascade before the lifecycle gate.
	return metav1.ObjectMeta{Name: name, Namespace: f.Namespace, Labels: labels(f)}
}

func podTemplate(f *fleet.CelldFleet, opts Options) corev1.PodTemplateSpec {
	s := f.Spec
	execution := s.EffectiveExecution()
	lifecycle := s.EffectiveLifecycle()
	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(execution.CPURequest), corev1.ResourceMemory: resource.MustParse(execution.MemoryRequest)},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(execution.MemoryLimit)},
	}
	if execution.CPULimit != "" {
		resources.Limits[corev1.ResourceCPU] = resource.MustParse(execution.CPULimit)
	}
	mode := "bucket"
	nodeField := "metadata.uid"
	advertise := "$(POD_IP):8081"
	if s.Profile == "PersistentFleet" {
		mode = "fleet"
		nodeField = "metadata.name"
		// Predecessor recovery consults the previous lease's peer address before
		// publishing a new lease. Stable ordinal DNS reaches retained follower
		// disks even when replacement Pods receive different IPs. The peers
		// Service publishes addresses before readiness for this recovery path.
		advertise = "$(CELLD_NODE)." + f.Name + "-peers." + f.Namespace + ".svc:8081"
	}
	env := []corev1.EnvVar{
		{Name: "POD_IP", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.podIP"}}},
		{Name: "CELLD_NODE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: nodeField}}},
		{Name: "CELLD_ADVERTISE", Value: advertise},
		{Name: "CELLD_BUCKET", Value: s.Storage.URL()},
		{Name: "AWS_REGION", Value: s.Storage.Region},
		{Name: "CELLD_DURABILITY", Value: mode},
		{Name: "CELLD_ADDR", Value: "0.0.0.0:8080"},
		{Name: "CELLD_INTERNAL_ADDR", Value: "0.0.0.0:8081"},
		{Name: "CELLD_WATCH", Value: "/work"},
		{Name: "CELLD_TTL_MS", Value: "10000"},
		{Name: "CELLD_SHUTDOWN_TOTAL_MS", Value: strconv.Itoa(int(lifecycle.ShutdownSeconds) * 1000)},
		{Name: "CELLD_TOKIO_THREADS", Value: "2"},
	}
	if execution.MaxResidentCells > 0 {
		env = append(env, corev1.EnvVar{Name: "CELLD_MAX_RESIDENT_CELLS", Value: strconv.Itoa(int(execution.MaxResidentCells))})
	}
	if execution.IdleEvictSeconds > 0 {
		env = append(env, corev1.EnvVar{Name: "CELLD_IDLE_EVICT_S", Value: strconv.Itoa(int(execution.IdleEvictSeconds))})
	}
	if endpoint := s.Storage.Endpoint; endpoint != nil {
		env = append(env, corev1.EnvVar{Name: "S3_ENDPOINT", Value: endpoint.URL})
		if parsed, _ := url.Parse(endpoint.URL); parsed.Scheme == "http" {
			env = append(env, corev1.EnvVar{Name: "AWS_ALLOW_HTTP", Value: "true"})
		}
		for _, key := range [][2]string{{"AWS_ACCESS_KEY_ID", "accessKeyId"}, {"AWS_SECRET_ACCESS_KEY", "secretAccessKey"}} {
			env = append(env, corev1.EnvVar{Name: key[0], ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{Name: endpoint.CredentialsSecretName, Key: key[1]}}})
		}
	} else if opts.LocalTest {
		env = append(env, corev1.EnvVar{Name: "S3_ENDPOINT", Value: "http://minio.celld-test-store.svc:9000"}, corev1.EnvVar{Name: "AWS_ALLOW_HTTP", Value: "true"}, corev1.EnvVar{Name: "AWS_ACCESS_KEY_ID", Value: "qualification"}, corev1.EnvVar{Name: "AWS_SECRET_ACCESS_KEY", Value: "qualification-only"})
	}
	for _, entry := range s.Env {
		v := corev1.EnvVar{Name: entry.Name}
		if entry.Value != nil {
			v.Value = *entry.Value
		} else if entry.SecretKeyRef != nil {
			ref := &corev1.SecretKeySelector{Key: entry.SecretKeyRef.Key}
			ref.Name = entry.SecretKeyRef.Name
			v.ValueFrom = &corev1.EnvVarSource{SecretKeyRef: ref}
		}
		env = append(env, v)
	}
	if t := s.Telemetry; t != nil {
		// Resource attributes let celld's OTLP signals join the operator's
		// celld_fleet_* series on namespace and fleet. Kubernetes names need
		// no percent-encoding. celld reads them from 0.6.0-ewhauser.2.
		env = append(env,
			corev1.EnvVar{Name: "CELLD_OTEL", Value: t.CollectorURL},
			corev1.EnvVar{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
			corev1.EnvVar{Name: "OTEL_RESOURCE_ATTRIBUTES", Value: "k8s.namespace.name=" + f.Namespace + ",k8s.pod.name=$(POD_NAME),celld.fleet.name=" + f.Name},
		)
		if t.Sampler != "" {
			env = append(env, corev1.EnvVar{Name: "OTEL_TRACES_SAMPLER", Value: t.Sampler})
		}
		if t.SamplerArg != "" {
			env = append(env, corev1.EnvVar{Name: "OTEL_TRACES_SAMPLER_ARG", Value: t.SamplerArg})
		}
		if t.FlushMilliseconds > 0 {
			env = append(env, corev1.EnvVar{Name: "CELLD_OTEL_FLUSH_MS", Value: strconv.FormatInt(t.FlushMilliseconds, 10)})
		}
		if t.FlushBytes > 0 {
			env = append(env, corev1.EnvVar{Name: "CELLD_OTEL_FLUSH_BYTES", Value: strconv.FormatInt(t.FlushBytes, 10)})
		}
		if t.HeadersSecretKeyRef != nil {
			ref := &corev1.SecretKeySelector{Key: t.HeadersSecretKeyRef.Key}
			ref.Name = t.HeadersSecretKeyRef.Name
			env = append(env, corev1.EnvVar{Name: "OTEL_EXPORTER_OTLP_HEADERS", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: ref}})
		}
	}
	env = append(env, exportEnv(s.Export)...)
	env = append(env, workloadTokenEnv(s.Identity)...)
	spread := corev1.TopologySpreadConstraint{
		MaxSkew:            1,
		TopologyKey:        corev1.LabelTopologyZone,
		WhenUnsatisfiable:  corev1.DoNotSchedule,
		LabelSelector:      selector(f),
		MinDomains:         new(s.Placement.AZCount),
		NodeAffinityPolicy: ptr.To(corev1.NodeInclusionPolicyHonor),
		NodeTaintsPolicy:   ptr.To(corev1.NodeInclusionPolicyHonor),
	}
	if s.Placement.Mode == "Relaxed" {
		spread.WhenUnsatisfiable = corev1.ScheduleAnyway
		spread.MinDomains = nil
	}
	pod := corev1.PodSpec{
		ServiceAccountName:            s.ServiceAccountName,
		AutomountServiceAccountToken:  new(false),
		TerminationGracePeriodSeconds: new(int64(lifecycle.TerminationGraceSeconds)),
		SecurityContext: &corev1.PodSecurityContext{
			RunAsUser:      new(int64(10001)),
			RunAsGroup:     new(int64(10001)),
			RunAsNonRoot:   new(true),
			FSGroup:        new(int64(10001)),
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Affinity: &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{
						{
							MatchExpressions: []corev1.NodeSelectorRequirement{
								{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: s.Placement.Zones},
								{Key: corev1.LabelOSStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"linux"}},
							},
						},
					},
				},
			},
		},
		TopologySpreadConstraints: []corev1.TopologySpreadConstraint{spread},
		Containers: []corev1.Container{
			{
				Name:            "celld",
				Image:           runtimeImage(f),
				ImagePullPolicy: corev1.PullIfNotPresent,
				Env:             env,
				SecurityContext: &corev1.SecurityContext{AllowPrivilegeEscalation: new(false), Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}},
				Ports:           []corev1.ContainerPort{{Name: "application", ContainerPort: 8080}, {Name: "peer", ContainerPort: 8081}},
				ReadinessProbe: &corev1.Probe{
					HTTPGet:          &corev1.HTTPGetAction{Path: "/.well-known/celld/health", Port: intstr.FromInt32(8080)},
					PeriodSeconds:    2,
					TimeoutSeconds:   1,
					FailureThreshold: 3,
					SuccessThreshold: 1,
				},
				Resources:    resources,
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/work"}},
			},
		},
	}
	hostTerm := corev1.PodAffinityTerm{LabelSelector: selector(f), TopologyKey: corev1.LabelHostname}
	pod.Affinity.PodAntiAffinity = &corev1.PodAntiAffinity{}
	if s.Placement.Mode == "Relaxed" {
		pod.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = []corev1.WeightedPodAffinityTerm{{Weight: 100, PodAffinityTerm: hostTerm}}
	} else {
		pod.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution = []corev1.PodAffinityTerm{hostTerm}
	}
	if s.Profile == "Bucket" {
		size := resource.MustParse(fmt.Sprintf("%dGi", s.Storage.SizeGiB))
		request := size.DeepCopy()
		if s.Storage.Scratch != nil {
			size = resource.MustParse(s.Storage.Scratch.Limit)
			request = resource.MustParse(s.Storage.Scratch.Request)
		}
		pod.Volumes = []corev1.Volume{{Name: "data", EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &size}}}
		pod.Containers[0].Resources.Requests[corev1.ResourceEphemeralStorage] = request
		pod.Containers[0].Resources.Limits[corev1.ResourceEphemeralStorage] = size
	}
	if k := exportKafka(s.Export); k != nil && k.PropertiesSecretKeyRef != nil {
		pod.Volumes = append(pod.Volumes, corev1.Volume{Name: exportKafkaVolume, Secret: &corev1.SecretVolumeSource{
			// Every key, so the properties can name the CA, client
			// certificate and key the same Secret carries.
			SecretName:  k.PropertiesSecretKeyRef.Name,
			DefaultMode: new(int32(0o440)),
		}})
		pod.Containers[0].VolumeMounts = append(pod.Containers[0].VolumeMounts, corev1.VolumeMount{Name: exportKafkaVolume, MountPath: exportKafkaDir, ReadOnly: true})
	}
	if v := workloadTokenVolume(s.Identity); v != nil {
		pod.Volumes = append(pod.Volumes, *v)
		pod.Containers[0].VolumeMounts = append(pod.Containers[0].VolumeMounts, corev1.VolumeMount{Name: workloadTokenVolumeName, MountPath: workloadTokenDir, ReadOnly: true})
	}
	if orderedBucket(f) {
		pod.SchedulingGates = []corev1.PodSchedulingGate{{Name: bucketZoneGate}}
		if s.Placement.Mode != "Relaxed" {
			pod.TopologySpreadConstraints = nil
		}
	}
	template := corev1.PodTemplateSpec{Labels: labels(f), Spec: pod}
	if len(s.PodAnnotations) != 0 {
		// Validation keeps these off the operator's own keys, which are written
		// after and win regardless.
		template.Annotations = maps.Clone(s.PodAnnotations)
	}
	if token := restartToken(f); token != "" {
		// A changed token rolls the template; the workload controller replaces
		// one member at a time.
		if template.Annotations == nil {
			template.Annotations = map[string]string{}
		}
		template.Annotations[restartTokenAnnotation] = token
	}
	meshTemplate(f, &template)
	return template
}

const restartTokenAnnotation = "celld.eric.dev/restart-token"

// restartToken is the requested restart. It rolls the Pod template, and the
// workload controller replaces one member at a time.
func restartToken(f *fleet.CelldFleet) string {
	if f.Spec.Maintenance == nil {
		return ""
	}
	return f.Spec.Maintenance.RestartToken
}

func workload(f *fleet.CelldFleet, opts Options) client.Object {
	template := podTemplate(f, opts)
	if f.Spec.Profile == "Bucket" && !orderedBucket(f) {
		return &appsv1.Deployment{
			ObjectMeta: metadata(f, f.Name),
			Spec: appsv1.DeploymentSpec{
				Replicas: new(f.Spec.Replicas),
				Selector: selector(f),
				Template: template,
				Strategy: appsv1.DeploymentStrategy{
					Type: appsv1.RollingUpdateDeploymentStrategyType,
					// One member at a time and no surge Pod, which required host
					// anti-affinity may be unable to place.
					RollingUpdate: &appsv1.RollingUpdateDeployment{MaxUnavailable: new(intstr.FromInt32(1)), MaxSurge: new(intstr.FromInt32(0))},
				},
			},
		}
	}
	// Ordered Bucket and PersistentFleet: the StatefulSet controller restarts
	// one member at a time, highest ordinal first, waiting for each to report
	// healthy. Ordinal identity keeps Ordered Bucket zone assignment
	// deterministic. Pod management policy is immutable, so fleets keep
	// Parallel; rolling updates still replace one ordinal at a time.
	sts := &appsv1.StatefulSet{
		ObjectMeta: metadata(f, f.Name),
		Spec: appsv1.StatefulSetSpec{
			Replicas:            new(f.Spec.Replicas),
			Selector:            selector(f),
			ServiceName:         f.Name + "-peers",
			PodManagementPolicy: appsv1.ParallelPodManagement,
			Template:            template,
			UpdateStrategy:      appsv1.StatefulSetUpdateStrategy{Type: appsv1.RollingUpdateStatefulSetStrategyType, RollingUpdate: &appsv1.RollingUpdateStatefulSetStrategy{Partition: new(int32(0))}},
			PersistentVolumeClaimRetentionPolicy: &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
				WhenDeleted: appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
				WhenScaled:  appsv1.RetainPersistentVolumeClaimRetentionPolicyType,
			},
		},
	}
	if f.Spec.Profile == "PersistentFleet" {
		// Every member keeps its claim across restart, upgrade and scale-in;
		// only fleet deletion removes claims (ADR 0024).
		sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{
			{
				Name:        "data",
				Labels:      labels(f),
				Annotations: map[string]string{"celld.eric.dev/storage-reservation": reservationName(f)},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes:      persistentAccessModes(opts),
					StorageClassName: new(f.Spec.Storage.StorageClassName),
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(fmt.Sprintf("%dGi", f.Spec.Storage.SizeGiB))}},
				},
			},
		}
	}
	return sts
}

func prerequisites(f *fleet.CelldFleet, opts Options) []client.Object {
	app := applicationService(f)
	peers := &corev1.Service{
		ObjectMeta: metadata(f, f.Name+"-peers"),
		Spec: corev1.ServiceSpec{
			Type:                     corev1.ServiceTypeClusterIP,
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 labels(f),
			// Peer RPC is an opaque byte stream. The standard appProtocol field keeps
			// service meshes and proxies from sniffing it as HTTP (#59); the port name
			// stays stable because Services created by earlier releases carry it.
			Ports: []corev1.ServicePort{{Name: "peer", Port: 8081, TargetPort: intstr.FromInt32(8081), AppProtocol: new("tcp")}},
		},
	}
	same := networkingv1.NetworkPolicyPeer{PodSelector: selector(f)}
	operator := networkingv1.NetworkPolicyPeer{
		NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": opts.OperatorNamespace}},
		PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "celld-operator"}},
	}
	tcp := corev1.ProtocolTCP
	udp := corev1.ProtocolUDP
	port := func(p int32) networkingv1.NetworkPolicyPort {
		return networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: new(intstr.FromInt32(p))}
	}
	policy := &networkingv1.NetworkPolicy{
		ObjectMeta: metadata(f, f.Name),
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: *selector(f),
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{From: []networkingv1.NetworkPolicyPeer{same, operator}, Ports: []networkingv1.NetworkPolicyPort{port(8081)}},
				{
					From:  []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"celld.eric.dev/client-of": f.Name}}}},
					Ports: []networkingv1.NetworkPolicyPort{port(8080)},
				},
			},
			Egress: []networkingv1.NetworkPolicyEgressRule{
				{To: []networkingv1.NetworkPolicyPeer{same}, Ports: []networkingv1.NetworkPolicyPort{port(8081)}},
				{
					To: []networkingv1.NetworkPolicyPeer{
						{
							NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "kube-system"}},
							PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"k8s-app": "kube-dns"}},
						},
					},
					Ports: []networkingv1.NetworkPolicyPort{port(53), {Protocol: &udp, Port: new(intstr.FromInt32(53))}},
				},
				// HTTPS for S3 and STS. IAM must restrict bucket access independently.
				{Ports: []networkingv1.NetworkPolicyPort{port(443)}},
				{
					To:    []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "169.254.170.23/32"}}},
					Ports: []networkingv1.NetworkPolicyPort{port(80)},
				},
			},
		},
	}
	if opts.LocalTest {
		policy.Spec.Egress = append(policy.Spec.Egress, networkingv1.NetworkPolicyEgressRule{
			To: []networkingv1.NetworkPolicyPeer{
				{
					NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "celld-test-store"}},
					PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app": "minio"}},
				},
			},
			Ports: []networkingv1.NetworkPolicyPort{port(9000)},
		})
	}
	if endpoint := f.Spec.Storage.Endpoint; endpoint != nil {
		policy.Spec.Egress = append(policy.Spec.Egress, destinationRule(endpoint.URL, endpoint.Egress))
	}
	if t := f.Spec.Telemetry; t != nil {
		policy.Spec.Egress = append(policy.Spec.Egress, destinationRule(t.CollectorURL, t.Egress))
	}
	if k := exportKafka(f.Spec.Export); k != nil {
		policy.Spec.Egress = append(policy.Spec.Egress, kafkaRule(k))
	}
	policy.Spec.Egress = append(policy.Spec.Egress, meshEgress(f)...)
	// A fleet tolerates losing any one member, so voluntary evictions such as
	// node drains proceed one at a time. A member that is not Ready counts
	// against the budget, so a drain waits for the previous member to return.
	unavailable := intstr.FromInt32(1)
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metadata(f, f.Name),
		Spec:       policyv1.PodDisruptionBudgetSpec{MaxUnavailable: &unavailable, Selector: selector(f)},
	}
	return []client.Object{policy, pdb, app, peers}
}

func applicationService(f *fleet.CelldFleet) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metadata(f, f.Name),
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: labels(f),
			Ports:    []corev1.ServicePort{{Name: "application", Port: 8080, TargetPort: intstr.FromInt32(8080)}},
		},
	}
}

func kafkaRule(k *fleet.ExportKafkaSpec) networkingv1.NetworkPolicyEgressRule {
	rule := networkingv1.NetworkPolicyEgressRule{To: []networkingv1.NetworkPolicyPeer{egressPeer(k.Egress)}}
	for _, p := range fleet.KafkaBrokerPorts(k.Brokers) {
		rule.Ports = append(rule.Ports, networkingv1.NetworkPolicyPort{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(p))})
	}
	return rule
}

func egressPeer(egress fleet.CollectorEgress) networkingv1.NetworkPolicyPeer {
	peer := networkingv1.NetworkPolicyPeer{}
	if egress.CIDR != "" {
		peer.IPBlock = &networkingv1.IPBlock{CIDR: egress.CIDR}
	} else {
		peer.PodSelector = &metav1.LabelSelector{MatchLabels: egress.PodLabels}
		if egress.Namespace != "" {
			peer.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": egress.Namespace}}
		}
	}
	return peer
}

func destinationRule(rawURL string, egress fleet.CollectorEgress) networkingv1.NetworkPolicyEgressRule {
	u, _ := url.Parse(rawURL) // validated before provisioning
	p := int32(80)
	if u.Scheme == "https" {
		p = 443
	}
	if u.Port() != "" {
		parsed, _ := strconv.Atoi(u.Port())
		p = int32(parsed)
	}
	return networkingv1.NetworkPolicyEgressRule{To: []networkingv1.NetworkPolicyPeer{egressPeer(egress)}, Ports: []networkingv1.NetworkPolicyPort{{Protocol: new(corev1.ProtocolTCP), Port: new(intstr.FromInt32(p))}}}
}
