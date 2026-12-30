package moduleapi

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestDiscovery(t *testing.T) {
	k := fake.NewSimpleClientset()
	check := func(want bool) {
		t.Helper()
		got, err := V2Enabled(k.Discovery())
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	check(false)
	list := &metav1.APIResourceList{GroupVersion: "deckhouse.io/v1beta1", APIResources: []metav1.APIResource{{Name: "other"}}}
	k.Resources = []*metav1.APIResourceList{list}
	check(false)
	list.APIResources = append(list.APIResources, metav1.APIResource{Name: "modules"})
	check(true)
	k.PrependReactor("get", "resource", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.NewUnauthorized("denied")
	})
	_, err := V2Enabled(k.Discovery())
	require.ErrorContains(t, err, "denied")
}

func TestFallbackErrors(t *testing.T) {
	c := &Client{V2: true}
	first := errors.NewUnauthorized("denied")
	second := errors.NewBadRequest("invalid config")
	var calls []bool
	err := c.Do(func(api *Client) error {
		calls = append(calls, api.V2)
		if api.V2 {
			return first
		}
		return second
	})
	require.ErrorIs(t, err, first)
	require.ErrorIs(t, err, second)
	require.Equal(t, []bool{true, false}, calls)
	require.True(t, c.V2)
}
