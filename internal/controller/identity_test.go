package controller

import (
	"testing"

	fleet "github.com/ewhauser/celld-operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func callbackIdentity() *fleet.IdentitySpec {
	return &fleet.IdentitySpec{ProjectedTokens: []fleet.ProjectedToken{
		{Name: "callback", Audience: "https://mesh.example/apps/workflow", ExpirationSeconds: 600},
		{Name: "audit", Audience: "audit"},
	}}
}

// Each token is projected for the fleet's ServiceAccount and served by celld
// on loopback; the API-server token stays unmounted.
func TestProjectedTokensRender(t *testing.T) {
	f := fixture("alpha", "bucket-alpha", "Bucket")
	f.Spec.Identity = callbackIdentity()
	pod := podTemplate(f, Options{}).Spec
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Fatal("API-server token must stay unmounted")
	}
	var volume *corev1.Volume
	for i := range pod.Volumes {
		if pod.Volumes[i].Name == workloadTokenVolumeName {
			volume = &pod.Volumes[i]
		}
	}
	if volume == nil || volume.Projected == nil || len(volume.Projected.Sources) != 2 {
		t.Fatalf("projected token volume missing: %+v", pod.Volumes)
	}
	first := volume.Projected.Sources[0].ServiceAccountToken
	if first.Audience != "https://mesh.example/apps/workflow" || *first.ExpirationSeconds != 600 || first.Path != "callback/token" {
		t.Fatalf("callback projection: %+v", first)
	}
	if second := volume.Projected.Sources[1].ServiceAccountToken; *second.ExpirationSeconds != 3600 || second.Path != "audit/token" {
		t.Fatalf("audit projection: %+v", second)
	}
	c := pod.Containers[0]
	mounted := false
	for _, m := range c.VolumeMounts {
		mounted = mounted || (m.Name == workloadTokenVolumeName && m.MountPath == workloadTokenDir && m.ReadOnly)
	}
	if !mounted {
		t.Fatalf("token volume not mounted read-only: %+v", c.VolumeMounts)
	}
	for name, want := range map[string]string{
		"CELLD_WORKLOAD_TOKEN_DIR":    workloadTokenDir,
		"CELLD_WORKLOAD_TOKENS":       "callback,audit",
		"CELLD_WORKLOAD_TOKEN_LISTEN": "127.0.0.1:9095",
	} {
		if got, _ := envValue(c.Env, name); got != want {
			t.Fatalf("%s = %q, want %q", name, got, want)
		}
	}
	for _, p := range c.Ports {
		if p.ContainerPort == fleet.WorkloadTokenPort {
			t.Fatal("token port must not be a container port")
		}
	}
}

func TestNoProjectedTokensRenderNothing(t *testing.T) {
	f := fixture("alpha", "bucket-alpha", "Bucket")
	f.Spec.Identity = &fleet.IdentitySpec{}
	pod := podTemplate(f, Options{}).Spec
	for _, v := range pod.Volumes {
		if v.Name == workloadTokenVolumeName {
			t.Fatal("empty identity projected a volume")
		}
	}
	if _, ok := envValue(pod.Containers[0].Env, "CELLD_WORKLOAD_TOKEN_DIR"); ok {
		t.Fatal("empty identity configured celld")
	}
}

// Identity is not part of the reservation, so adding it to a live fleet rolls
// the template and records the audiences in status.
func TestProjectedTokensChangeRollsOutAndReportsStatus(t *testing.T) {
	f := fixture("alpha", "bucket-alpha", "PersistentFleet")
	r := setup(t, f)
	f = reconcile(t, r, f)
	if f.Status.Identity != nil {
		t.Fatalf("identity status without tokens: %+v", f.Status.Identity)
	}
	f.Spec.Identity = callbackIdentity()
	if err := r.Update(t.Context(), f); err != nil {
		t.Fatal(err)
	}
	got := reconcile(t, r, f)
	if c := meta.FindStatusCondition(got.Status.Conditions, "Ready"); c != nil && c.Reason == "StorageScopeConflict" {
		t.Fatalf("identity change refused: %s", c.Message)
	}
	sts := &appsv1.StatefulSet{}
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(f), sts); err != nil {
		t.Fatal(err)
	}
	if !matches(workload(got, r.Options), sts) {
		t.Fatal("workload does not match the changed fleet")
	}
	if got.Status.Identity == nil || len(got.Status.Identity.ProjectedTokens) != 2 {
		t.Fatalf("identity status: %+v", got.Status.Identity)
	}
	want := fleet.ProjectedTokenStatus{Name: "callback", Audience: "https://mesh.example/apps/workflow", URL: "http://127.0.0.1:9095/tokens/callback"}
	if got.Status.Identity.ProjectedTokens[0] != want {
		t.Fatalf("callback status = %+v", got.Status.Identity.ProjectedTokens[0])
	}
}
