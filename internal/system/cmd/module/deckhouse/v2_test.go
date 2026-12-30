package deckhouse

import (
	"context"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"

	"github.com/deckhouse/deckhouse-cli/internal/moduleapi"
	"github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"
)

func TestEnabledModules(t *testing.T) {
	var items []runtime.Object
	for name, ready := range map[string]string{"z": "True", "a": "False", "off": "False", "pending": "Unknown", "global": "True"} {
		items = append(items, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "deckhouse.io/v1beta1",
			"kind":       "Module",
			"metadata":   map[string]any{"name": name},
			"status": map[string]any{
				"enabled":    name != "off",
				"conditions": []any{map[string]any{"type": "Ready", "status": ready}},
			},
		}})
	}
	d := fake.NewSimpleDynamicClient(runtime.NewScheme(), items...)
	got, err := enabledModules(t.Context(), d.Resource(moduleapi.Module))
	require.NoError(t, err)
	require.Equal(t, []string{"a", "pending", "z"}, got["enabledModules"])
}

type packageTransport struct{}

func (packageTransport) Get(_ context.Context, path string, q url.Values) (*apiclient.Response, error) {
	body := `{"info":{"values":{"test":true},"repository":{"password":"hidden"}}}`
	if path == "/api/v1/packages/global/dump" {
		body = `{"info":{"values":{"global":true}}}`
	}
	if q.Get("name") == "app" {
		body = `{"namespace":"default"}`
	}
	if path == "/api/v1/packages/snapshots/example" {
		body = `{"hook":{}}`
	}
	return &apiclient.Response{StatusCode: 200, Body: []byte(body)}, nil
}

func TestPackageData(t *testing.T) {
	c := apiclient.New(packageTransport{})
	for name, want := range map[string]string{"example": `{"test":true}`, "global": `{"global":true}`} {
		data, err := packageData(t.Context(), c, name, "values", "json")
		require.NoError(t, err)
		require.JSONEq(t, want, string(data))
	}
	_, err := packageData(t.Context(), c, "app", "values", "json")
	require.ErrorContains(t, err, "no active revision")
	data, err := packageData(t.Context(), c, "example", "snapshots", "json")
	require.NoError(t, err)
	require.JSONEq(t, `{"hook":{}}`, string(data))
}
