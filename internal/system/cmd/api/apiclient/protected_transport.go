/*
Copyright 2026 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package apiclient

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"
)

// controllerAPIServerName is the DNS name in the serving certificate that all controller replicas share.
// A replica is reached by its Pod IP, so its certificate is verified against this name.
const controllerAPIServerName = "deckhouse-kube-rbac-proxy.d8-system.svc"

// ProtectedTransport connects over HTTPS to the controller container's "self" port (default 4222).
// The controller checks each request against Kubernetes RBAC.
// It presents kubeconfig credentials and verifies the controller's serving certificate.
type ProtectedTransport struct {
	httpClient *http.Client
	endpoint   *url.URL
}

// NewProtectedTransport targets an HTTPS origin, such as https://<pod-ip>:4222.
// caPEM contains the CA of that origin, which can differ from the API server CA.
// The request context and config.Timeout bound requests, including long profiles.
func NewProtectedTransport(config *rest.Config, endpoint string, caPEM []byte) (*ProtectedTransport, error) {
	if config == nil {
		return nil, errors.New("kubeconfig REST configuration is required")
	}

	endpointURL, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse protected controller API endpoint: %w", err)
	}

	if endpointURL.Scheme != "https" || endpointURL.Hostname() == "" || endpointURL.User != nil ||
		(endpointURL.Path != "" && endpointURL.Path != "/") || endpointURL.RawQuery != "" ||
		endpointURL.ForceQuery || endpointURL.Fragment != "" || endpointURL.Opaque != "" {
		return nil, errors.New("protected controller API endpoint must be an HTTPS origin without credentials, path, query or fragment")
	}

	if !x509.NewCertPool().AppendCertsFromPEM(caPEM) {
		return nil, errors.New("protected controller API CA must contain a PEM certificate")
	}

	// The endpoint authorizes the authenticated identity, not Impersonate-* headers.
	impersonation := config.Impersonate
	if impersonation.UserName != "" || impersonation.UID != "" || len(impersonation.Groups) != 0 || len(impersonation.Extra) != 0 {
		return nil, errors.New("protected controller API access does not support kubeconfig impersonation")
	}

	if config.Transport != nil || config.WrapTransport != nil {
		return nil, errors.New("protected controller API access does not support custom kubeconfig transports")
	}

	// Credential plugins need the original Kubernetes cluster information.
	kubeConfig := rest.CopyConfig(config)

	transportConfig, err := kubeConfig.TransportConfig()
	if err != nil {
		return nil, fmt.Errorf("configure kubeconfig authentication: %w", err)
	}

	// Keep client credentials, but verify the endpoint against its own CA and name.
	transportConfig.TLS.CAFile = ""
	transportConfig.TLS.CAData = bytes.Clone(caPEM)
	transportConfig.TLS.Insecure = false
	transportConfig.TLS.ServerName = controllerAPIServerName

	roundTripper, err := transport.New(transportConfig)
	if err != nil {
		return nil, fmt.Errorf("create protected controller API transport: %w", err)
	}

	return &ProtectedTransport{
		httpClient: &http.Client{
			Transport: roundTripper,
			Timeout:   config.Timeout,
			// Redirects must not send a bearer token or client certificate elsewhere.
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		endpoint: endpointURL,
	}, nil
}

// Get requests the escaped controller path as given and preserves the response.
// Authentication failures and redirects are returned without a fallback transport.
func (t *ProtectedTransport) Get(ctx context.Context, path string, query url.Values) (*Response, error) {
	route, err := url.ParseRequestURI(path)
	if err != nil || !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") {
		return nil, errors.New("controller path must be an absolute URL path")
	}

	if route.RawQuery != "" || route.ForceQuery || strings.Contains(path, "#") {
		return nil, errors.New("controller path must not contain a query or fragment")
	}

	for segment := range strings.SplitSeq(route.Path, "/") {
		if segment == "." || segment == ".." {
			return nil, errors.New("controller path must not contain dot segments")
		}
	}

	requestURL := *t.endpoint
	requestURL.Path = route.Path
	requestURL.RawPath = route.RawPath
	requestURL.RawQuery = query.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("build protected controller API request: %w", err)
	}

	resp, err := t.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET %s through the protected controller API: %w", path, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("GET %s through the protected controller API: read body: %w", path, err)
	}

	return &Response{StatusCode: resp.StatusCode, Body: body}, nil
}
