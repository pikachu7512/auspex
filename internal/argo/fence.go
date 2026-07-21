package argo

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	"auspex/internal/executor"
)

// FenceAnnotation on a Rollout holds the executor's fence state (see
// executor.CheckFence): the newest Auspex fence that acted on it and the
// idempotency keys already applied.
const FenceAnnotation = "auspex.dev/fence"

// PauseRollout pauses the rollout (spec.paused = true) as one fenced write:
// it reads the Rollout, checks the fence annotation, and writes the pause
// together with the new fence using the Rollout's resourceVersion, so a
// concurrent writer makes it re-read and check again. A zombie whose token is
// older than the last one that acted gets executor.ErrStale; a repeated key
// is a no-op (applied = false).
func (c *Client) PauseRollout(ctx context.Context, namespace, name string, f executor.Fence) (bool, error) {
	return c.fencedUpdate(ctx, namespace, name, f, func(u *unstructured.Unstructured) error {
		return unstructured.SetNestedField(u.Object, true, "spec", "paused")
	})
}

// ResumeRollout un-pauses the rollout (spec.paused = false), fenced like
// PauseRollout. Argo then carries on with its steps.
func (c *Client) ResumeRollout(ctx context.Context, namespace, name string, f executor.Fence) (bool, error) {
	return c.fencedUpdate(ctx, namespace, name, f, func(u *unstructured.Unstructured) error {
		return unstructured.SetNestedField(u.Object, false, "spec", "paused")
	})
}

// AbortRollout rolls the canary back: status.abort = true, which is what
// `kubectl argo rollouts abort` does. Argo then sends all traffic to stable
// and scales the canary down.
//
// abort lives in the status subresource, which can't be written in the same
// update as the fence annotation. So the fence is written first (the zombie
// check), then the abort. Aborting is idempotent, so the abort is sent even
// when the key was already applied: a crash between the two writes is
// repaired by the resend.
func (c *Client) AbortRollout(ctx context.Context, namespace, name string, f executor.Fence) (bool, error) {
	applied, err := c.fencedUpdate(ctx, namespace, name, f, nil)
	if err != nil {
		return false, err
	}
	_, err = c.dyn.Resource(rolloutsGVR).Namespace(namespace).Patch(ctx, name, types.MergePatchType,
		[]byte(`{"status":{"abort":true}}`), metav1.PatchOptions{}, "status")
	return applied, err
}

// fencedUpdate checks the fence annotation and, if the action may run,
// writes the new fence and mutate's change in one resourceVersion-checked
// update (retried on conflict).
func (c *Client) fencedUpdate(ctx context.Context, namespace, name string, f executor.Fence,
	mutate func(*unstructured.Unstructured) error) (applied bool, err error) {
	rc := c.dyn.Resource(rolloutsGVR).Namespace(namespace)
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		u, err := rc.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		ann := u.GetAnnotations()
		next, apply, err := executor.CheckFence(ann[FenceAnnotation], f)
		if err != nil || !apply {
			applied = false
			return err
		}
		if ann == nil {
			ann = map[string]string{}
		}
		ann[FenceAnnotation] = next
		u.SetAnnotations(ann)
		if mutate != nil {
			if err := mutate(u); err != nil {
				return err
			}
		}
		_, err = rc.Update(ctx, u, metav1.UpdateOptions{}) // conflicts if anyone wrote since our Get
		applied = err == nil
		return err
	})
	return applied, err
}
