// Package argo reads Argo Rollouts through the Kubernetes API. Read-only for
// now; pausing and aborting arrive with the action executor.
package argo

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"

	"auspex/internal/watch"
)

var rolloutsGVR = schema.GroupVersionResource{Group: "argoproj.io", Version: "v1alpha1", Resource: "rollouts"}

// Client reads Rollouts.
type Client struct {
	dyn dynamic.Interface
}

// New builds a client from the usual kubeconfig rules (KUBECONFIG or
// ~/.kube/config). kubeContext picks a context; empty means the current one.
func New(kubeContext string) (*Client, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	overrides := &clientcmd.ConfigOverrides{CurrentContext: kubeContext}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("kubeconfig: %w", err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Client{dyn: dyn}, nil
}

// Get returns the status of one Rollout.
func (c *Client) Get(ctx context.Context, namespace, name string) (watch.RolloutStatus, error) {
	u, err := c.dyn.Resource(rolloutsGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return watch.RolloutStatus{}, err
	}
	return statusFrom(u), nil
}

func statusFrom(u *unstructured.Unstructured) watch.RolloutStatus {
	str := func(path ...string) string {
		s, _, _ := unstructured.NestedString(u.Object, path...)
		return s
	}
	aborted, _, _ := unstructured.NestedBool(u.Object, "status", "abort")
	weight, _, _ := unstructured.NestedInt64(u.Object, "status", "canary", "weights", "canary", "weight")
	return watch.RolloutStatus{
		Phase:       str("status", "phase"),
		StableHash:  str("status", "stableRS"),
		CurrentHash: str("status", "currentPodHash"),
		Aborted:     aborted,
		Weight:      int(weight),
	}
}
