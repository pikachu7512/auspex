package argo

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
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
func (c *Client) PauseRollout(ctx context.Context, namespace, name string, f executor.Fence) (applied bool, err error) {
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
		if err := unstructured.SetNestedField(u.Object, true, "spec", "paused"); err != nil {
			return err
		}
		_, err = rc.Update(ctx, u, metav1.UpdateOptions{}) // conflicts if anyone wrote since our Get
		applied = err == nil
		return err
	})
	return applied, err
}
