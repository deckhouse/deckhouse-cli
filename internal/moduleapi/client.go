// Package moduleapi selects the served Deckhouse module API once per command.
package moduleapi

import (
	"fmt"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
)

var (
	Module       = schema.GroupVersionResource{Group: "deckhouse.io", Version: "v1beta1", Resource: "modules"}
	LegacyModule = schema.GroupVersionResource{Group: "deckhouse.io", Version: "v1alpha1", Resource: "modules"}
	ModuleConfig = schema.GroupVersionResource{Group: "deckhouse.io", Version: "v1alpha1", Resource: "moduleconfigs"}
)

type Client struct {
	dynamic.Interface
	V2           bool
	discoveryErr error
	OnFallback   func(error)
}

func Discover(d dynamic.Interface, discoveryClient discovery.DiscoveryInterface) *Client {
	v2, err := V2Enabled(discoveryClient)
	return &Client{Interface: d, V2: v2, discoveryErr: err}
}

// WithFallback retries the entire operation once on legacy resources. Retrying
// just the failed request could patch a different object without reading it.
// A failed v2 operation never changes the API choice for other operations.
func WithFallback[T any](c *Client, run func(*Client) (T, error)) (T, error) {
	first := c.discoveryErr
	if c.V2 {
		result, err := run(c)
		if err == nil {
			return result, nil
		}

		first = err
	}

	if first == nil {
		return run(c)
	}

	if c.OnFallback != nil {
		c.OnFallback(first)
	}

	result, err := run(&Client{Interface: c.Interface})
	if err != nil {
		return result, fmt.Errorf("Module v2: %w; legacy API: %w", first, err)
	}

	return result, nil
}

func (c *Client) Do(run func(*Client) error) error {
	_, err := WithFallback(c, func(api *Client) (struct{}, error) { return struct{}{}, run(api) })
	return err
}

// V2Enabled checks the resource itself. Other v1beta1 resources can be served
// with Module v2 disabled, and v1alpha1 Modules remain served after migration.
func V2Enabled(discoveryClient discovery.DiscoveryInterface) (bool, error) {
	list, err := discoveryClient.ServerResourcesForGroupVersion(Module.GroupVersion().String())
	if errors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("discover Module API: %w", err)
	}

	for _, r := range list.APIResources {
		if r.Name == Module.Resource {
			return true, nil
		}
	}

	return false, nil
}

func (c *Client) Config() dynamic.ResourceInterface {
	if c.V2 {
		return c.Resource(Module)
	}

	return c.Resource(ModuleConfig)
}

func (c *Client) Modules() dynamic.ResourceInterface {
	if c.V2 {
		return c.Resource(Module)
	}

	return c.Resource(LegacyModule)
}
