package controller

import (
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	fleet "github.com/ewhauser/celld-operator/api/v1alpha1"
)

const (
	workloadTokenVolumeName = "workload-tokens"
	// Each token is projected to workloadTokenDir/<name>/token; celld reads
	// that file again on every request, so kubelet rotation needs no restart.
	workloadTokenDir = "/var/run/celld/tokens"
)

func projectedTokens(identity *fleet.IdentitySpec) []fleet.ProjectedToken {
	if identity == nil {
		return nil
	}
	return identity.ProjectedTokens
}

// workloadTokenEnv configures celld's loopback token listener. celld refuses
// a non-loopback listener, so the token never reaches the application or peer
// ports.
func workloadTokenEnv(identity *fleet.IdentitySpec) []corev1.EnvVar {
	tokens := projectedTokens(identity)
	if len(tokens) == 0 {
		return nil
	}
	names := make([]string, len(tokens))
	for i, t := range tokens {
		names[i] = t.Name
	}
	return []corev1.EnvVar{
		{Name: "CELLD_WORKLOAD_TOKEN_DIR", Value: workloadTokenDir},
		{Name: "CELLD_WORKLOAD_TOKENS", Value: strings.Join(names, ",")},
		{Name: "CELLD_WORKLOAD_TOKEN_LISTEN", Value: "127.0.0.1:" + strconv.Itoa(fleet.WorkloadTokenPort)},
	}
}

// workloadTokenVolume projects one audience-bound token per entry for the
// Pod's ServiceAccount. It is independent of automountServiceAccountToken,
// which stays off, so the Pod never holds an API-server token.
func workloadTokenVolume(identity *fleet.IdentitySpec) *corev1.Volume {
	tokens := projectedTokens(identity)
	if len(tokens) == 0 {
		return nil
	}
	sources := make([]corev1.VolumeProjection, len(tokens))
	for i, t := range tokens {
		sources[i] = corev1.VolumeProjection{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
			Audience:          t.Audience,
			ExpirationSeconds: new(t.Expiration()),
			Path:              t.Name + "/token",
		}}
	}
	return &corev1.Volume{Name: workloadTokenVolumeName, Projected: &corev1.ProjectedVolumeSource{
		Sources:     sources,
		DefaultMode: new(int32(0o440)),
	}}
}

func identityStatus(identity *fleet.IdentitySpec) *fleet.IdentityStatus {
	tokens := projectedTokens(identity)
	if len(tokens) == 0 {
		return nil
	}
	status := &fleet.IdentityStatus{ProjectedTokens: make([]fleet.ProjectedTokenStatus, len(tokens))}
	for i, t := range tokens {
		status.ProjectedTokens[i] = fleet.ProjectedTokenStatus{Name: t.Name, Audience: t.Audience, URL: fleet.WorkloadTokenURL(t.Name)}
	}
	return status
}
