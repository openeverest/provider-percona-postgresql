package provider

import (
	"encoding/json"
	"fmt"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/openeverest/provider-percona-postgresql/definition/components"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
)

const (
	storageReclaimRetain = "Retain"
	storageReclaimDelete = "Delete"
)

// validateStorageReclaimPolicy checks the engine's storageReclaimPolicy.
func validateStorageReclaimPolicy(engine corev1alpha1.ComponentSpec) error {
	if engine.Parameters == nil || len(engine.Parameters.Raw) == 0 {
		return nil
	}
	params := &components.PostgresqlParameters{}
	if err := json.Unmarshal(engine.Parameters.Raw, params); err != nil {
		return fmt.Errorf("decode engine component parameters: %w", err)
	}
	switch params.StorageReclaimPolicy {
	case "", storageReclaimRetain, storageReclaimDelete:
		return nil
	}
	return fmt.Errorf("%q: must be %q or %q", params.StorageReclaimPolicy, storageReclaimRetain, storageReclaimDelete)
}

// deleteStorageRequested reports whether the data volumes go away with the
// Instance: unless asked to Retain them, they do. A value that cannot be read
// keeps them, since deletion cannot be undone.
func deleteStorageRequested(instance *corev1alpha1.Instance) bool {
	engine := instance.Spec.Components[common.ComponentEngine]
	if engine.Parameters == nil || len(engine.Parameters.Raw) == 0 {
		return true
	}
	params := &components.PostgresqlParameters{}
	if err := json.Unmarshal(engine.Parameters.Raw, params); err != nil {
		return false
	}
	return params.StorageReclaimPolicy == "" || params.StorageReclaimPolicy == storageReclaimDelete
}

// syncDeletePVCFinalizer makes the live cluster carry the operator's
// delete-pvc finalizer only under the Delete policy. Applying the cluster
// without it is not enough: no apply happens during a restore or Cleanup, and
// an apply cannot drop a finalizer another field manager also owns.
func syncDeletePVCFinalizer(c *controller.Context, live *pgv2.PerconaPGCluster) error {
	if live.ResourceVersion == "" || !live.DeletionTimestamp.IsZero() {
		return nil
	}
	updated := live.DeepCopy()
	var changed bool
	if deleteStorageRequested(c.Instance()) {
		changed = controllerutil.AddFinalizer(updated, finalizerDeletePVC)
	} else {
		changed = controllerutil.RemoveFinalizer(updated, finalizerDeletePVC)
	}
	if !changed {
		return nil
	}
	patch := client.MergeFromWithOptions(live, client.MergeFromWithOptimisticLock{})
	if err := c.Client().Patch(c.Context(), updated, patch); err != nil {
		return fmt.Errorf("update %s finalizer on PerconaPGCluster %q: %w", finalizerDeletePVC, live.Name, err)
	}
	updated.DeepCopyInto(live)
	return nil
}
