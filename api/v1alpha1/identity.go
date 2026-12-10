package v1alpha1

import (
	"fmt"
	"net/url"
	"regexp"
	"strconv"
)

// WorkloadTokenPort is the loopback port where celld serves projected tokens
// to Workers. It is fixed, so a script can be configured with its URL ahead
// of the fleet, and it is never a container port: only processes in the Pod's
// network namespace reach it.
const WorkloadTokenPort = 9095

// WorkloadTokenURL is the loopback URL a Worker fetches for a named token.
func WorkloadTokenURL(name string) string {
	return "http://127.0.0.1:" + strconv.Itoa(WorkloadTokenPort) + "/tokens/" + name
}

// IdentitySpec configures credentials the fleet's Workers can present to
// other services.
type IdentitySpec struct {
	// Audience-bound Kubernetes ServiceAccount tokens for the fleet's
	// serviceAccountName. The kubelet projects and rotates each token, and
	// celld serves it to Workers on loopback only, at
	// http://127.0.0.1:9095/tokens/<name>. Every Worker on the fleet can fetch
	// every token, so use this only on fleets that run trusted scripts.
	// Needs a celld that serves workload tokens. Adding, changing or removing
	// an entry rolls members one at a time.
	// +optional
	// +kubebuilder:validation:MaxItems=8
	// +listType=map
	// +listMapKey=name
	ProjectedTokens []ProjectedToken `json:"projectedTokens,omitempty"`
}

// ProjectedToken is one audience-bound ServiceAccount token.
type ProjectedToken struct {
	// Name in the loopback URL path. Lowercase letters, digits and '-',
	// starting with a letter.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// Audience the token is bound to, normally the URL or identifier the
	// receiving service verifies.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	Audience string `json:"audience"`
	// Requested lifetime. The kubelet refreshes the token at 80% of it.
	// Kubernetes requires at least 600 seconds.
	// +optional
	// +kubebuilder:default=3600
	// +kubebuilder:validation:Minimum=600
	// +kubebuilder:validation:Maximum=86400
	ExpirationSeconds int64 `json:"expirationSeconds,omitempty"`
}

// IdentityStatus records which audiences the fleet's Workers can obtain
// tokens for, as an audit trail.
type IdentityStatus struct {
	// Tokens in the generation this status reflects.
	// +optional
	// +listType=map
	// +listMapKey=name
	ProjectedTokens []ProjectedTokenStatus `json:"projectedTokens,omitempty"`
}

// ProjectedTokenStatus is one token a Worker can fetch.
type ProjectedTokenStatus struct {
	Name     string `json:"name"`
	Audience string `json:"audience"`
	// Loopback URL Workers fetch the current token from.
	URL string `json:"url"`
}

var projectedTokenName = regexp.MustCompile(`^[a-z]([-a-z0-9]*[a-z0-9])?$`)

// Expiration returns the requested lifetime with its default.
func (t ProjectedToken) Expiration() int64 {
	if t.ExpirationSeconds == 0 {
		return 3600
	}
	return t.ExpirationSeconds
}

func validateIdentity(identity *IdentitySpec) error {
	if identity == nil {
		return nil
	}
	if len(identity.ProjectedTokens) > 8 {
		return fmt.Errorf("identity.projectedTokens may contain at most 8 entries")
	}
	seen := map[string]bool{}
	for _, t := range identity.ProjectedTokens {
		if len(t.Name) > 63 || !projectedTokenName.MatchString(t.Name) {
			return fmt.Errorf("identity.projectedTokens name %q must be a DNS label starting with a letter", t.Name)
		}
		if seen[t.Name] {
			return fmt.Errorf("duplicate identity.projectedTokens name %q", t.Name)
		}
		seen[t.Name] = true
		if t.Audience == "" || len(t.Audience) > 1024 {
			return fmt.Errorf("identity.projectedTokens %q audience must be 1-1024 bytes", t.Name)
		}
		if u, err := url.Parse(t.Audience); err == nil && u.Scheme != "" && u.User != nil {
			return fmt.Errorf("identity.projectedTokens %q audience may not carry credentials", t.Name)
		}
		if e := t.ExpirationSeconds; e != 0 && (e < 600 || e > 86400) {
			return fmt.Errorf("identity.projectedTokens %q expirationSeconds must be between 600 and 86400", t.Name)
		}
	}
	return nil
}
