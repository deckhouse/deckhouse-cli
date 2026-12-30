package moduleconfig

import (
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"

	"github.com/deckhouse/deckhouse-cli/internal/moduleapi"
)

func TestModuleV2State(t *testing.T) {
	d := fake.NewSimpleDynamicClient(runtime.NewScheme())
	c := &moduleapi.Client{Interface: d, V2: true}
	_, err := SetEnabledState(c, "example", Enabled)
	require.ErrorContains(t, err, "--package-version")
	require.Len(t, d.Actions(), 1)
	require.Equal(t, moduleapi.Module, d.Actions()[0].GetResource())
	_, err = CreateModule(t.Context(), c, "example", "v1.2.3", "repo")
	require.NoError(t, err)
	_, err = CreateModule(t.Context(), c, "example", "v2.0.0", "other")
	require.Error(t, err)
	result, err := SetEnabledState(c, "example", Enabled)
	require.NoError(t, err)
	require.Equal(t, AlreadyInState, result.Status)
	_, err = SetMaintenanceState(c, "example", NoResourceReconciliation)
	require.NoError(t, err)
	_, err = SetEnabledState(c, "example", Disabled)
	require.NoError(t, err)
	getSpec := func() map[string]any {
		obj, err := c.Modules().Get(t.Context(), "example", metav1.GetOptions{})
		require.NoError(t, err)
		return obj.Object["spec"].(map[string]any)
	}
	require.Equal(t, map[string]any{"enabled": false, "packageVersion": "v1.2.3", "packageRepositoryName": "repo", "maintenance": "NoResourceReconciliation"}, getSpec())
	_, err = SetMaintenanceState(c, "example", DefaultReconciliation)
	require.NoError(t, err)
	require.NotContains(t, getSpec(), "maintenance")
}
