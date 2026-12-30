package modulereleases

import (
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"

	"github.com/deckhouse/deckhouse-cli/internal/moduleapi"
)

func plannedModule() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "deckhouse.io/v1beta1", "kind": "Module",
		"metadata": map[string]any{"name": "example", "resourceVersion": "12"},
		"spec":     map[string]any{"packageVersion": "v1.0.0", "enabled": true},
		"status":   map[string]any{"currentVersion": map[string]any{"version": "v1.0.0"}, "update": map[string]any{"plan": []any{"v1.1.0", "v1.2.0"}}},
	}}
}

func TestUpdateModule(t *testing.T) {
	ctx := t.Context()
	d := fake.NewSimpleDynamicClient(runtime.NewScheme(), plannedModule())
	modules := d.Resource(moduleapi.Module)
	names, err := CompleteUpdates(ctx, modules, "", Approve)
	require.NoError(t, err)
	require.Equal(t, []string{"example"}, names)
	changed, err := UpdateModule(ctx, modules, "example", "1.2.0", Approve)
	require.Error(t, err)
	require.False(t, changed)
	changed, err = UpdateModule(ctx, modules, "example", "1.1.0", Approve)
	require.NoError(t, err)
	require.True(t, changed)
	changed, err = UpdateModule(ctx, modules, "example", "v1.1.0", Approve)
	require.NoError(t, err)
	require.False(t, changed)
	_, err = UpdateModule(ctx, modules, "example", "v1.2.0", Approve)
	require.Error(t, err)
	changed, err = UpdateModule(ctx, modules, "example", "v1.2.0", ApplyNow)
	require.NoError(t, err)
	require.True(t, changed)
	changed, err = UpdateModule(ctx, modules, "example", "v1.1.0", ApplyNow)
	require.NoError(t, err)
	require.False(t, changed)
	obj, err := modules.Get(ctx, "example", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "v1.2.0", obj.GetAnnotations()[applyNowAnnotation])
	require.Equal(t, map[string]any{"packageVersion": "v1.1.0", "enabled": true}, obj.Object["spec"])
}

func TestAutomaticUpdate(t *testing.T) {
	obj := plannedModule()
	require.NoError(t, unstructured.SetNestedField(obj.Object, "v1.0.1", "status", "update", "automaticVersion"))
	versions, err := updateVersions(obj, ApplyNow)
	require.NoError(t, err)
	require.Equal(t, []string{"v1.0.1", "v1.1.0", "v1.2.0"}, versions)
	versions, err = updateVersions(obj, Approve)
	require.NoError(t, err)
	require.Empty(t, versions)
	obj.SetAnnotations(map[string]string{"packages.deckhouse.io/dev-mode": "true"})
	versions, err = updateVersions(obj, ApplyNow)
	require.NoError(t, err)
	require.Empty(t, versions)
}
