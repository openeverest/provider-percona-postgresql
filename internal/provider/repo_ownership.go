package provider

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// providerFieldManager is the field manager the provider runtime applies the
// PerconaPGCluster with: provider-<provider name>, see
// provider-runtime/controller Context.Apply.
const providerFieldManager = "provider-" + common.ProviderName

// pgBackRestFieldsPath is where the managed fields of a PerconaPGCluster keep
// its pgBackRest configuration.
var pgBackRestFieldsPath = []string{"f:spec", "f:backups", "f:pgbackrest"}

// retiredRepos returns the repos of the slots the live cluster has as
// retiring (see migrateRepoSlotPaths) that desired, the cluster the provider
// is about to apply, neither has as retiring nor renders any longer: their
// migration is complete, or their storage is gone.
func retiredRepos(live, desired *pgv2.PerconaPGCluster) []string {
	rendered := make(map[string]bool, len(desired.Spec.Backups.PGBackRest.Repos))
	for _, repo := range desired.Spec.Backups.PGBackRest.Repos {
		rendered[repo.Name] = true
	}
	retiring := make(map[int]bool)
	for _, r := range loadRetiringRepoSlots(desired) {
		retiring[r.Slot] = true
	}
	var out []string
	for _, r := range loadRetiringRepoSlots(live) {
		repoName := pgBackRestRepoName(r.Slot)
		if retiring[r.Slot] || rendered[repoName] || slices.Contains(out, repoName) {
			continue
		}
		out = append(out, repoName)
	}
	return out
}

// retiredRepoFields returns, as paths of managed-fields keys, what the live
// cluster has of the repos retiredRepos returns and desired leaves out: each
// repo and its repoN-* global options, and the credentials projections when
// desired drops one with the credentials of such a repo. The projections are
// atomic, so the provider's apply replaces them whole and mostly owns them
// alone already; they go with the repos all the same, as pgBackRest refuses
// every command while a configured repo lacks its credentials.
func retiredRepoFields(live, desired *pgv2.PerconaPGCluster, clusterName string) [][]string {
	retired := retiredRepos(live, desired)
	if len(retired) == 0 {
		return nil
	}
	at := func(keys ...string) []string {
		return append(slices.Clone(pgBackRestFieldsPath), keys...)
	}
	pgBackRest := live.Spec.Backups.PGBackRest
	var paths [][]string
	for _, repoName := range retired {
		if hasRepo(live, repoName) {
			paths = append(paths, at("f:repos", repoListKey(repoName)))
		}
		for _, option := range slices.Sorted(maps.Keys(pgBackRest.Global)) {
			if _, kept := desired.Spec.Backups.PGBackRest.Global[option]; !kept && strings.HasPrefix(option, repoName+"-") {
				paths = append(paths, at("f:global", "f:"+option))
			}
		}
	}
	if dropsRetiredCredentials(live, desired, clusterName, retired) {
		paths = append(paths, at("f:configuration"))
	}
	return paths
}

// dropsRetiredCredentials reports whether desired leaves out a projection of
// the live cluster that holds the credentials of a retired repo: a
// foreignConfiguration, such as OpenEverest v1's Secret for all repos, or the
// repo's own Secret.
func dropsRetiredCredentials(live, desired *pgv2.PerconaPGCluster, clusterName string, retired []string) bool {
	own := make(map[string]bool, len(retired))
	for _, repoName := range retired {
		own[pgBackRestCredentialSecretName(clusterName, repoName)] = true
	}
	foreign := foreignConfiguration(live, clusterName)
	for _, projection := range live.Spec.Backups.PGBackRest.Configuration {
		isRetired := projection.Secret != nil && own[projection.Secret.Name]
		isForeign := slices.ContainsFunc(foreign, func(p corev1.VolumeProjection) bool { return equality.Semantic.DeepEqual(p, projection) })
		kept := slices.ContainsFunc(desired.Spec.Backups.PGBackRest.Configuration, func(p corev1.VolumeProjection) bool {
			return equality.Semantic.DeepEqual(p, projection)
		})
		if (isRetired || isForeign) && !kept {
			return true
		}
	}
	return false
}

// repoListKey is the managed-fields key of the repo repoName in
// spec.backups.pgbackrest.repos, a list map keyed by name.
func repoListKey(repoName string) string {
	key, _ := json.Marshal(map[string]string{"name": repoName})
	return "k:" + string(key)
}

// applyCluster applies cluster, removing on the way the repos whose slot
// migration is complete: see giveRetiredRepos.
func applyCluster(c *controller.Context, cluster *pgv2.PerconaPGCluster) error {
	if err := giveRetiredRepos(c, cluster); err != nil {
		return err
	}
	return c.Apply(cluster)
}

// giveRetiredRepos makes the provider's field manager the only owner of what
// retiredRepoFields returns for the live cluster, so that applying desired,
// which leaves those fields out, removes them.
//
// An adopted cluster needs this. OpenEverest v1's field manager (an Update
// manager) still owns v1's repo1, its repo1-* options and its credentials
// projection: the provider renders them verbatim while the storage moves to
// another slot, and so only shares them. Server-side apply keeps a field
// another manager owns when the provider stops applying it, but replaces
// the credentials projections whole, as they are atomic. Without this the
// cluster would keep repo1 without its credentials, and pgBackRest would
// refuse every command, for every repo.
//
// The patch changes no spec, only who owns it, so the operator rolls the
// pods once, for the apply that removes the fields. It is guarded by the
// cluster's resourceVersion: when the cluster changed since it was read (or
// the cache it was read from lags), the patch fails and so does Sync, before
// the apply, and the next reconcile tries again. The apply must not run without it: it would remove the
// retiring annotation, the only record that the fields are to go.
func giveRetiredRepos(c *controller.Context, desired *pgv2.PerconaPGCluster) error {
	live := &pgv2.PerconaPGCluster{}
	if exists, err := c.Exists(live, c.Name()); err != nil || !exists {
		return err
	}
	paths := retiredRepoFields(live, desired, c.Name())
	if len(paths) == 0 || len(live.ManagedFields) == 0 {
		return nil
	}
	entries, changed, err := giveFields(live.ManagedFields, pgv2.GroupVersion.String(), providerFieldManager, paths, metav1.Now())
	if err != nil {
		return fmt.Errorf("give the retired repos of PerconaPGCluster %q to %s: %w", c.Name(), providerFieldManager, err)
	}
	if !changed {
		return nil
	}
	var ops []map[string]any
	if live.UID != "" {
		ops = append(ops, map[string]any{"op": "test", "path": "/metadata/uid", "value": live.UID})
	}
	ops = append(ops,
		map[string]any{"op": "test", "path": "/metadata/resourceVersion", "value": live.ResourceVersion},
		map[string]any{"op": "replace", "path": "/metadata/managedFields", "value": entries},
	)
	patch, err := json.Marshal(ops)
	if err != nil {
		return fmt.Errorf("encode the managed fields of PerconaPGCluster %q: %w", c.Name(), err)
	}
	if err := c.Client().Patch(c.Context(), live, client.RawPatch(types.JSONPatchType, patch)); err != nil {
		return fmt.Errorf("give the retired repos of PerconaPGCluster %q to %s: %w", c.Name(), providerFieldManager, err)
	}
	return nil
}

// giveFields returns entries with the fields at paths, paths of
// managed-fields keys, owned by manager alone, as an apply of apiVersion, at
// now when manager had no such entry: every other manager's ownership of
// them, and of what they hold, moves to manager. A field no manager owns
// becomes manager's too. An entry left owning nothing is dropped. It reports
// whether that changes anything.
func giveFields(entries []metav1.ManagedFieldsEntry, apiVersion, manager string, paths [][]string, now metav1.Time) ([]metav1.ManagedFieldsEntry, bool, error) {
	given := make(map[string]any)
	for _, keys := range paths {
		mergeAt(given, keys, make(map[string]any))
	}
	out := make([]metav1.ManagedFieldsEntry, 0, len(entries)+1)
	target := -1
	changed := false
	for _, e := range entries {
		if target < 0 && e.Manager == manager && e.Operation == metav1.ManagedFieldsOperationApply && e.Subresource == "" {
			target = len(out)
			out = append(out, e)
			continue
		}
		set, err := fieldSet(e)
		if err != nil {
			return nil, false, err
		}
		taken := false
		for _, keys := range paths {
			if sub, ok := detach(set, keys); ok {
				mergeAt(given, keys, sub)
				taken = true
			}
		}
		if !taken {
			out = append(out, e)
			continue
		}
		changed = true
		if len(set) == 0 {
			continue
		}
		raw, err := json.Marshal(set)
		if err != nil {
			return nil, false, err
		}
		e.FieldsV1 = metav1.NewFieldsV1(string(raw))
		out = append(out, e)
	}
	if target < 0 {
		out = append(out, metav1.ManagedFieldsEntry{
			Manager: manager, Operation: metav1.ManagedFieldsOperationApply, APIVersion: apiVersion,
			Time: &now, FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1("{}"),
		})
		target = len(out) - 1
	}
	set, err := fieldSet(out[target])
	if err != nil {
		return nil, false, err
	}
	for _, keys := range paths {
		if !hasField(set, keys) {
			changed = true
		}
	}
	if !changed {
		return entries, false, nil
	}
	merge(set, given)
	raw, err := json.Marshal(set)
	if err != nil {
		return nil, false, err
	}
	out[target].FieldsV1 = metav1.NewFieldsV1(string(raw))
	return out, true, nil
}

// fieldSet decodes the set of fields e owns.
func fieldSet(e metav1.ManagedFieldsEntry) (map[string]any, error) {
	set := make(map[string]any)
	if e.FieldsV1 == nil {
		return set, nil
	}
	if err := json.Unmarshal(e.FieldsV1.GetRawBytes(), &set); err != nil {
		return nil, fmt.Errorf("decode the fields of %s: %w", e.Manager, err)
	}
	return set, nil
}

// hasField reports whether set has the node at keys.
func hasField(set map[string]any, keys []string) bool {
	node := set
	for _, k := range keys {
		next, ok := node[k].(map[string]any)
		if !ok {
			return false
		}
		node = next
	}
	return true
}

// detach removes the node at keys from set, with the parents it leaves
// empty, and returns it.
func detach(set map[string]any, keys []string) (map[string]any, bool) {
	if len(keys) == 0 {
		return nil, false
	}
	child, ok := set[keys[0]].(map[string]any)
	if !ok {
		return nil, false
	}
	if len(keys) == 1 {
		delete(set, keys[0])
		return child, true
	}
	sub, ok := detach(child, keys[1:])
	if ok && len(child) == 0 {
		delete(set, keys[0])
	}
	return sub, ok
}

// mergeAt merges sub into the node at keys of set, creating it.
func mergeAt(set map[string]any, keys []string, sub map[string]any) {
	node := set
	for _, k := range keys {
		next, ok := node[k].(map[string]any)
		if !ok {
			next = make(map[string]any)
			node[k] = next
		}
		node = next
	}
	merge(node, sub)
}

// merge adds the fields of src to dst.
func merge(dst, src map[string]any) {
	for k, v := range src {
		s, ok := v.(map[string]any)
		if !ok {
			dst[k] = v
			continue
		}
		d, ok := dst[k].(map[string]any)
		if !ok {
			d = make(map[string]any)
			dst[k] = d
		}
		merge(d, s)
	}
}
