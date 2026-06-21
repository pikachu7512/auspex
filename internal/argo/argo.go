// Package argo talks to Argo Rollouts (and the canary's pods) through the
// Kubernetes API. Pause is the only write; from week 6 it is called by the
// action executor through the outbox instead of directly.
package argo

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"auspex/internal/watch"
)

var rolloutsGVR = schema.GroupVersionResource{Group: "argoproj.io", Version: "v1alpha1", Resource: "rollouts"}

// Client reads Rollouts.
type Client struct {
	dyn  dynamic.Interface
	core kubernetes.Interface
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
	core, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Client{dyn: dyn, core: core}, nil
}

// Get returns the status of one Rollout.
func (c *Client) Get(ctx context.Context, namespace, name string) (watch.RolloutStatus, error) {
	u, err := c.dyn.Resource(rolloutsGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return watch.RolloutStatus{}, err
	}
	return statusFrom(u), nil
}

// Pause stops the rollout where it is (spec.paused = true), the same as
// `kubectl argo rollouts pause`. Pausing twice is harmless.
func (c *Client) Pause(ctx context.Context, namespace, name string) error {
	_, err := c.dyn.Resource(rolloutsGVR).Namespace(namespace).Patch(ctx, name,
		types.MergePatchType, []byte(`{"spec":{"paused":true}}`), metav1.PatchOptions{})
	return err
}

// PodRestarts sums container restarts over the pods of one Argo ReplicaSet
// (label rollouts-pod-template-hash). Sidecars such as the Linkerd proxy run
// as init containers and are not counted.
func (c *Client) PodRestarts(ctx context.Context, namespace, podTemplateHash string) (int, error) {
	pods, err := c.core.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "rollouts-pod-template-hash=" + podTemplateHash,
	})
	if err != nil {
		return 0, err
	}
	n := 0
	for _, p := range pods.Items {
		for _, cs := range p.Status.ContainerStatuses {
			n += int(cs.RestartCount)
		}
	}
	return n, nil
}

func statusFrom(u *unstructured.Unstructured) watch.RolloutStatus {
	str := func(path ...string) string {
		s, _, _ := unstructured.NestedString(u.Object, path...)
		return s
	}
	aborted, _, _ := unstructured.NestedBool(u.Object, "status", "abort")
	paused, _, _ := unstructured.NestedBool(u.Object, "spec", "paused")
	weight, _, _ := unstructured.NestedInt64(u.Object, "status", "canary", "weights", "canary", "weight")
	return watch.RolloutStatus{
		Phase:       str("status", "phase"),
		StableHash:  str("status", "stableRS"),
		CurrentHash: str("status", "currentPodHash"),
		Aborted:     aborted,
		Paused:      paused,
		Weight:      int(weight),
	}
}
