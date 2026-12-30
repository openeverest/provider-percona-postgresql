package provider

import (
	"context"
	"encoding/json"
	"testing"

	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
	"github.com/openeverest/provider-percona-postgresql/internal/common"
	pgv2 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/pgv2.percona.com/v2"
	upstreamv1beta1 "github.com/percona/percona-postgresql-operator/v3/pkg/apis/upstream.pgv2.percona.com/v1beta1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/managedfields"
	clientgoapplyconfigurations "k8s.io/client-go/applyconfigurations"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/kube-openapi/pkg/validation/spec"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// v1FieldManager is the field manager OpenEverest v1 wrote its
// PerconaPGClusters with, an Update manager.
const v1FieldManager = "everest-operator"

// pgClusterTypeConverter returns a type converter for PerconaPGCluster that
// merges spec.backups.pgbackrest the way its CRD has the API server merge
// it: repos is a list map keyed by name, global a map, configuration atomic.
// What it leaves out it deduces, as for a schemaless object.
func pgClusterTypeConverter(t *testing.T) managedfields.TypeConverter {
	t.Helper()
	open := func(properties map[string]spec.Schema) spec.Schema {
		s := spec.Schema{SchemaProps: spec.SchemaProps{Type: spec.StringOrArray{"object"}, Properties: properties}}
		s.AddExtension("x-kubernetes-preserve-unknown-fields", true)
		return s
	}
	str := *spec.StringProperty()
	repos := spec.Schema{SchemaProps: spec.SchemaProps{
		Type:  spec.StringOrArray{"array"},
		Items: &spec.SchemaOrArray{Schema: ptr(open(map[string]spec.Schema{"name": str}))},
	}}
	repos.AddExtension("x-kubernetes-list-type", "map")
	repos.AddExtension("x-kubernetes-list-map-keys", []any{"name"})
	configuration := spec.Schema{SchemaProps: spec.SchemaProps{
		Type:  spec.StringOrArray{"array"},
		Items: &spec.SchemaOrArray{Schema: ptr(open(nil))},
	}}
	configuration.AddExtension("x-kubernetes-list-type", "atomic")
	global := *spec.MapProperty(&str)

	cluster := spec.Schema{SchemaProps: spec.SchemaProps{
		Type: spec.StringOrArray{"object"},
		Properties: map[string]spec.Schema{
			"apiVersion": str,
			"kind":       str,
			"metadata":   open(nil),
			"spec": open(map[string]spec.Schema{
				"backups": open(map[string]spec.Schema{
					"pgbackrest": open(map[string]spec.Schema{
						"repos":         repos,
						"global":        global,
						"configuration": configuration,
					}),
				}),
			}),
			"status": open(nil),
		},
	}}
	cluster.AddExtension("x-kubernetes-group-version-kind", []any{map[string]any{
		"group": pgv2.GroupVersion.Group, "version": pgv2.GroupVersion.Version, "kind": "PerconaPGCluster",
	}})
	tc, err := managedfields.NewTypeConverter(map[string]*spec.Schema{"com.percona.pgv2.v2.PerconaPGCluster": &cluster}, false)
	require.NoError(t, err)
	return tc
}

func ptr[T any](v T) *T { return &v }

// ssaCluster is a PerconaPGCluster pg in a fake API server that tracks field
// managers as a real one does, with the objects newRepoTestContext has.
type ssaCluster struct {
	c *controller.Context
	// writes are the patches and applies of the PerconaPGCluster, in order.
	writes []string
	// beforePatch and afterPatch, when set, run around each patch of the
	// PerconaPGCluster.
	beforePatch, afterPatch func(ctx context.Context, k8s client.WithWatch)
}

func newSSACluster(t *testing.T, in *oecorev1.Instance, objs ...client.Object) *ssaCluster {
	t.Helper()
	sc := &ssaCluster{}
	scheme, fixtures := repoTestFixtures(t)
	clientGoScheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(clientGoScheme))
	isCluster := func(obj runtime.ApplyConfiguration) bool {
		u, ok := obj.(interface{ GetKind() string })
		return ok && u.GetKind() == "PerconaPGCluster"
	}
	k8s := fake.NewClientBuilder().
		WithScheme(scheme).
		WithReturnManagedFields().
		WithTypeConverters(pgClusterTypeConverter(t), clientgoapplyconfigurations.NewTypeConverter(clientGoScheme), managedfields.NewDeducedTypeConverter()).
		WithObjects(append(objs, fixtures...)...).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, k8s client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*pgv2.PerconaPGCluster); !ok {
					return k8s.Patch(ctx, obj, patch, opts...)
				}
				sc.writes = append(sc.writes, "patch")
				if sc.beforePatch != nil {
					sc.beforePatch(ctx, k8s)
				}
				if err := k8s.Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
				if sc.afterPatch != nil {
					sc.afterPatch(ctx, k8s)
				}
				return nil
			},
			Apply: func(ctx context.Context, k8s client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if isCluster(obj) {
					sc.writes = append(sc.writes, "apply")
				}
				return k8s.Apply(ctx, obj, opts...)
			},
		}).
		Build()
	sc.c = controller.NewContext(t.Context(), k8s, in, common.ProviderName)
	return sc
}

// live returns the PerconaPGCluster as the API server has it.
func (sc *ssaCluster) live(t *testing.T) *pgv2.PerconaPGCluster {
	t.Helper()
	cluster := &pgv2.PerconaPGCluster{}
	require.NoError(t, sc.c.Get(cluster, "pg"))
	return cluster
}

// render renders the backups of the Instance as Sync does.
func (sc *ssaCluster) render(t *testing.T) *pgv2.PerconaPGCluster {
	t.Helper()
	cluster := &pgv2.PerconaPGCluster{ObjectMeta: metav1.ObjectMeta{Name: "pg", Namespace: repoTestNamespace}}
	_, err := applyBackupSettings(sc.c, cluster, false)
	require.NoError(t, err)
	return cluster
}

// reconcile renders the backups of the Instance and applies the cluster, as
// Sync does.
func (sc *ssaCluster) reconcile(t *testing.T) error {
	t.Helper()
	return applyCluster(sc.c, sc.render(t))
}

// setRepoStatus does what the operator does once it has created the stanzas
// of the repos in stanzaCreated.
func (sc *ssaCluster) setRepoStatus(t *testing.T, stanzaCreated ...string) {
	t.Helper()
	cluster := sc.live(t)
	cluster.Status.PGBackRest = &upstreamv1beta1.PGBackRestStatus{}
	for _, name := range stanzaCreated {
		cluster.Status.PGBackRest.Repos = append(cluster.Status.PGBackRest.Repos, upstreamv1beta1.RepoStatus{Name: name, StanzaCreated: true})
	}
	require.NoError(t, sc.c.Client().Update(sc.c.Context(), cluster, client.FieldOwner("percona-postgresql-operator")))
}

// v1CredentialsProjection is OpenEverest v1's Secret with the credentials of
// all repos.
var v1CredentialsProjection = corev1.VolumeProjection{
	Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "pg-pgbackrest-secrets"}},
}

func credentialsProjection(name string) corev1.VolumeProjection {
	return corev1.VolumeProjection{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: name}}}
}

// adoptedCluster returns the PerconaPGCluster pg that OpenEverest v1 created,
// as its field manager, for the storage aws, and that the provider adopted for
// the Instance in: repo1 on v1's path, with its credentials in v1's Secret
// for all repos, and a global option of no repo. aws is on its way from repo1
// to repo2: repo2 has its stanza but no backup yet.
func adoptedCluster(t *testing.T, in *oecorev1.Instance, objs ...client.Object) *ssaCluster {
	t.Helper()
	sc := newSSACluster(t, in, objs...)
	v1 := &pgv2.PerconaPGCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "pg", Namespace: repoTestNamespace},
		Spec: pgv2.PerconaPGClusterSpec{Backups: pgv2.Backups{PGBackRest: pgv2.PGBackRestArchive{
			Repos: []upstreamv1beta1.PGBackRestRepo{
				{Name: "repo1", S3: &upstreamv1beta1.RepoS3{Bucket: "v1-bucket", Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1"}},
			},
			Global: map[string]string{
				"repo1-path":           "/pg-pgbouncer/dbc-uid-123",
				"repo1-retention-full": "3",
				"log-level-console":    "info",
			},
			Configuration: []corev1.VolumeProjection{v1CredentialsProjection},
		}}},
	}
	// What the migration tool's handover leaves before the provider's first
	// apply.
	require.NoError(t, controllerutil.SetControllerReference(in, v1, sc.c.Client().Scheme()))
	require.NoError(t, sc.c.Client().Create(sc.c.Context(), v1, client.FieldOwner(v1FieldManager)))
	sc.setRepoStatus(t, "repo1")

	require.NoError(t, sc.reconcile(t))
	live := sc.live(t)
	require.Contains(t, repoNames(live), "repo1")
	require.Contains(t, repoNames(live), "repo2")
	require.JSONEq(t, `[{"slot":0,"storage":"aws"}]`, live.Annotations[repoPathMigrationAnnotation])
	sc.setRepoStatus(t, repoNames(live)...)
	sc.writes = nil
	return sc
}

// completeMigration gives repo2 its first backup, which completes aws's
// migration.
func (sc *ssaCluster) completeMigration(t *testing.T) {
	t.Helper()
	require.NoError(t, sc.c.Client().Create(sc.c.Context(), succeededBackup("pg-repo2-full-abcde", "pg", "repo2")))
}

// assertRepo1Kept asserts that cluster still has v1's repo1 as v1 set it up.
func assertRepo1Kept(t *testing.T, cluster *pgv2.PerconaPGCluster) {
	t.Helper()
	pgBackRest := cluster.Spec.Backups.PGBackRest
	assert.Contains(t, repoNames(cluster), "repo1")
	assert.Equal(t, "/pg-pgbouncer/dbc-uid-123", pgBackRest.Global["repo1-path"])
	assert.Equal(t, "3", pgBackRest.Global["repo1-retention-full"])
	assert.Contains(t, pgBackRest.Configuration, v1CredentialsProjection)
	assert.JSONEq(t, `[{"slot":0,"storage":"aws"}]`, cluster.Annotations[repoPathMigrationAnnotation])
}

// assertRepo1Removed asserts that cluster has nothing left of v1's repo1,
// and still has the global option of no repo.
func assertRepo1Removed(t *testing.T, cluster *pgv2.PerconaPGCluster) {
	t.Helper()
	pgBackRest := cluster.Spec.Backups.PGBackRest
	assert.NotContains(t, repoNames(cluster), "repo1")
	assert.NotContains(t, pgBackRest.Global, "repo1-path")
	assert.NotContains(t, pgBackRest.Global, "repo1-retention-full")
	assert.NotContains(t, pgBackRest.Configuration, v1CredentialsProjection)
	assert.Equal(t, "info", pgBackRest.Global["log-level-console"], "a global option of no repo stays")
	assert.Equal(t, "/team-a/backups/everest/pg/pg-uid/aws", pgBackRest.Global["repo2-path"])
	assert.Contains(t, pgBackRest.Configuration, credentialsProjection("pg-pgbackrest-repo2-creds"))
	assert.NotContains(t, cluster.Annotations, repoPathMigrationAnnotation)
}

// After a v1-to-v2 adoption v1's field manager still owns repo1, its repo1-*
// options and its credentials projection, which the provider rendered
// verbatim during the migration: server-side apply alone keeps them once the
// provider stops, except the projection, which is atomic.
func TestApplyCluster_RemovesRetiredRepoCoOwned(t *testing.T) {
	t.Parallel()

	t.Run("keeps v1's repo until the migration completes", func(t *testing.T) {
		t.Parallel()
		sc := adoptedCluster(t, backupInstance("aws"), s3Storage("aws", awsParameters, nil)...)

		require.NoError(t, sc.reconcile(t))

		assert.Equal(t, []string{"apply"}, sc.writes)
		assertRepo1Kept(t, sc.live(t))
	})

	t.Run("server-side apply alone leaves repo1 without credentials", func(t *testing.T) {
		t.Parallel()
		sc := adoptedCluster(t, backupInstance("aws"), s3Storage("aws", awsParameters, nil)...)
		sc.completeMigration(t)

		require.NoError(t, sc.c.Apply(sc.render(t)))

		// What pre-tag e2e found: pgBackRest refuses every command.
		pgBackRest := sc.live(t).Spec.Backups.PGBackRest
		assert.ElementsMatch(t, []string{"repo1", "repo2"}, repoNames(sc.live(t)))
		assert.Equal(t, "/pg-pgbouncer/dbc-uid-123", pgBackRest.Global["repo1-path"])
		assert.Equal(t, []corev1.VolumeProjection{credentialsProjection("pg-pgbackrest-repo2-creds")}, pgBackRest.Configuration)
	})

	t.Run("removes repo1, its options and credentials in one write once the migration completes", func(t *testing.T) {
		t.Parallel()
		sc := adoptedCluster(t, backupInstance("aws"), s3Storage("aws", awsParameters, nil)...)
		sc.completeMigration(t)
		before := sc.live(t)
		var afterPatch *pgv2.PerconaPGCluster
		sc.afterPatch = func(ctx context.Context, k8s client.WithWatch) {
			afterPatch = &pgv2.PerconaPGCluster{}
			assert.NoError(t, k8s.Get(ctx, client.ObjectKeyFromObject(before), afterPatch))
		}

		require.NoError(t, sc.reconcile(t))

		assert.Equal(t, []string{"patch", "apply"}, sc.writes)
		require.NotNil(t, afterPatch)
		assert.Equal(t, before.Spec, afterPatch.Spec, "the patch only changes who owns the fields, so the operator rolls the pods once")
		assert.Equal(t, []string{"repo2"}, repoNames(sc.live(t)))
		assertRepo1Removed(t, sc.live(t))

		sc.writes = nil
		require.NoError(t, sc.reconcile(t))
		assert.Equal(t, []string{"apply"}, sc.writes, "nothing left to give")
		assertRepo1Removed(t, sc.live(t))
	})

	t.Run("keeps the other repos", func(t *testing.T) {
		t.Parallel()
		objs := append(s3Storage("aws", awsParameters, nil), s3Storage("new", awsParameters, nil)...)
		sc := adoptedCluster(t, backupInstance("aws", "new"), objs...)
		require.Contains(t, repoNames(sc.live(t)), "repo3")
		sc.completeMigration(t)

		require.NoError(t, sc.reconcile(t))

		live := sc.live(t)
		assert.ElementsMatch(t, []string{"repo2", "repo3"}, repoNames(live))
		assertRepo1Removed(t, live)
		assert.Equal(t, "/team-a/backups/everest/pg/pg-uid/new", live.Spec.Backups.PGBackRest.Global["repo3-path"])
		assert.Contains(t, live.Spec.Backups.PGBackRest.Configuration, credentialsProjection("pg-pgbackrest-repo3-creds"))
	})

	t.Run("doesn't apply when the cluster changes before the patch, and tries again", func(t *testing.T) {
		t.Parallel()
		sc := adoptedCluster(t, backupInstance("aws"), s3Storage("aws", awsParameters, nil)...)
		sc.completeMigration(t)
		sc.beforePatch = func(ctx context.Context, k8s client.WithWatch) {
			sc.beforePatch = nil
			// The operator updates the status in between.
			cluster := &pgv2.PerconaPGCluster{}
			require.NoError(t, k8s.Get(ctx, client.ObjectKey{Namespace: repoTestNamespace, Name: "pg"}, cluster))
			cluster.Status.State = pgv2.AppStateReady
			require.NoError(t, k8s.Update(ctx, cluster, client.FieldOwner("percona-postgresql-operator")))
		}

		require.Error(t, sc.reconcile(t))
		assert.Equal(t, []string{"patch"}, sc.writes, "no apply without the patch")
		assertRepo1Kept(t, sc.live(t))

		sc.writes = nil
		require.NoError(t, sc.reconcile(t))
		assert.Equal(t, []string{"patch", "apply"}, sc.writes)
		assertRepo1Removed(t, sc.live(t))
	})
}

func TestRetiredRepoFields(t *testing.T) {
	t.Parallel()

	live := migratingLiveCluster(true)
	live.Spec.Backups.PGBackRest.Global["repo1-retention-full"] = "3"
	live.Spec.Backups.PGBackRest.Global["log-level-console"] = "info"
	live.Spec.Backups.PGBackRest.Configuration = []corev1.VolumeProjection{
		v1CredentialsProjection, credentialsProjection("pg-pgbackrest-repo2-creds"),
	}
	desired := func(retiring string, repos ...string) *pgv2.PerconaPGCluster {
		cluster := &pgv2.PerconaPGCluster{}
		if retiring != "" {
			cluster.Annotations = map[string]string{repoPathMigrationAnnotation: retiring}
		}
		cluster.Spec.Backups.PGBackRest.Global = map[string]string{}
		for _, name := range repos {
			cluster.Spec.Backups.PGBackRest.Repos = append(cluster.Spec.Backups.PGBackRest.Repos, upstreamv1beta1.PGBackRestRepo{Name: name})
			cluster.Spec.Backups.PGBackRest.Global[name+"-path"] = "/" + name
			cluster.Spec.Backups.PGBackRest.Configuration = append(cluster.Spec.Backups.PGBackRest.Configuration, credentialsProjection("pg-pgbackrest-"+name+"-creds"))
		}
		return cluster
	}
	at := func(keys ...string) []string { return append([]string{"f:spec", "f:backups", "f:pgbackrest"}, keys...) }

	t.Run("none while the migration goes on", func(t *testing.T) {
		t.Parallel()
		held := desired(`[{"slot":0,"storage":"aws"}]`, "repo2")
		assert.Empty(t, retiredRepoFields(live, held, "pg"))
	})

	t.Run("the repo, its options and the credentials once it completes", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, [][]string{
			at("f:repos", `k:{"name":"repo1"}`),
			at("f:global", "f:repo1-path"),
			at("f:global", "f:repo1-retention-full"),
			at("f:configuration"),
		}, retiredRepoFields(live, desired("", "repo2"), "pg"))
	})

	t.Run("not the repo of the slot when another storage has it", func(t *testing.T) {
		t.Parallel()
		reused := desired("", "repo1", "repo2")
		reused.Spec.Backups.PGBackRest.Configuration = append(reused.Spec.Backups.PGBackRest.Configuration, v1CredentialsProjection)
		assert.Empty(t, retiredRepoFields(live, reused, "pg"))
	})

	t.Run("none for a cluster with no migration", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, retiredRepoFields(liveBackupCluster(`{"aws":0}`), desired("", "repo1"), "pg"))
	})
}

func TestGiveFields(t *testing.T) {
	t.Parallel()

	now := metav1.Now()
	fields := func(t *testing.T, v string) *metav1.FieldsV1 {
		t.Helper()
		require.True(t, json.Valid([]byte(v)), v)
		return metav1.NewFieldsV1(v)
	}
	entries := []metav1.ManagedFieldsEntry{
		{Manager: v1FieldManager, Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: "pgv2.percona.com/v2", FieldsType: "FieldsV1", FieldsV1: fields(t,
			`{"f:spec":{"f:backups":{"f:pgbackrest":{"f:global":{".":{},"f:log-level-console":{},"f:repo1-path":{}},"f:repos":{".":{},"k:{\"name\":\"repo1\"}":{".":{},"f:name":{},"f:s3":{"f:bucket":{}}}}}}}}`)},
		{Manager: "kubectl-edit", Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: "pgv2.percona.com/v2", FieldsType: "FieldsV1", FieldsV1: fields(t,
			`{"f:spec":{"f:backups":{"f:pgbackrest":{"f:global":{"f:repo1-path":{}}}}}}`)},
		{Manager: providerFieldManager, Operation: metav1.ManagedFieldsOperationApply, APIVersion: "pgv2.percona.com/v2", FieldsType: "FieldsV1", FieldsV1: fields(t,
			`{"f:spec":{"f:backups":{"f:pgbackrest":{"f:global":{"f:repo2-path":{}},"f:repos":{"k:{\"name\":\"repo2\"}":{".":{},"f:name":{}}}}}}}`)},
		{Manager: "percona-postgresql-operator", Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: "pgv2.percona.com/v2", Subresource: "status", FieldsType: "FieldsV1", FieldsV1: fields(t,
			`{"f:status":{"f:state":{}}}`)},
	}
	at := func(keys ...string) []string { return append([]string{"f:spec", "f:backups", "f:pgbackrest"}, keys...) }

	paths := [][]string{at("f:repos", `k:{"name":"repo1"}`), at("f:global", "f:repo1-path")}
	got, changed, err := giveFields(entries, "pgv2.percona.com/v2", providerFieldManager, paths, now)
	require.NoError(t, err)
	assert.True(t, changed)

	require.Len(t, got, 3, "kubectl-edit owned nothing else")
	assert.Equal(t, v1FieldManager, got[0].Manager)
	assert.JSONEq(t, `{"f:spec":{"f:backups":{"f:pgbackrest":{"f:global":{".":{},"f:log-level-console":{}},"f:repos":{".":{}}}}}}`, string(got[0].FieldsV1.GetRawBytes()))
	assert.Equal(t, providerFieldManager, got[1].Manager)
	assert.JSONEq(t, `{"f:spec":{"f:backups":{"f:pgbackrest":{"f:global":{"f:repo1-path":{},"f:repo2-path":{}},"f:repos":{"k:{\"name\":\"repo1\"}":{".":{},"f:name":{},"f:s3":{"f:bucket":{}}},"k:{\"name\":\"repo2\"}":{".":{},"f:name":{}}}}}}}`, string(got[1].FieldsV1.GetRawBytes()))
	assert.Equal(t, entries[3], got[2], "the status is not given")

	t.Run("changes nothing once given", func(t *testing.T) {
		t.Parallel()
		again, changed, err := giveFields(got, "pgv2.percona.com/v2", providerFieldManager, paths, now)
		require.NoError(t, err)
		assert.False(t, changed)
		assert.Equal(t, got, again)
	})

	t.Run("adds an apply entry for a manager with none", func(t *testing.T) {
		t.Parallel()
		got, changed, err := giveFields(entries[:1], "pgv2.percona.com/v2", providerFieldManager, [][]string{at("f:global", "f:repo1-path")}, now)
		require.NoError(t, err)
		assert.True(t, changed)
		require.Len(t, got, 2)
		assert.Equal(t, metav1.ManagedFieldsEntry{
			Manager: providerFieldManager, Operation: metav1.ManagedFieldsOperationApply, APIVersion: "pgv2.percona.com/v2",
			Time: &now, FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(`{"f:spec":{"f:backups":{"f:pgbackrest":{"f:global":{"f:repo1-path":{}}}}}}`),
		}, got[1])
	})
}
