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

package dataio

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	safeClient "github.com/deckhouse/deckhouse-cli/pkg/libsaferequest/client"
)

// PublishPortFlag sets the port of the published data endpoint.
const PublishPortFlag = "publish-port"

// AddPublishPortFlag registers PublishPortFlag.
func AddPublishPortFlag(flags *pflag.FlagSet) {
	flags.Int(PublishPortFlag, 0,
		"port of the published data endpoint (status.publicURL); 0 takes the kubeconfig server port "+
			"when status.publicURL names the same host without a port")
}

// ReadPublishPort returns the value of PublishPortFlag, or zero when the command does not define it.
func ReadPublishPort(flags *pflag.FlagSet) (int, error) {
	if flags.Lookup(PublishPortFlag) == nil {
		return 0, nil
	}

	port, err := flags.GetInt(PublishPortFlag)
	if err != nil {
		return 0, fmt.Errorf("reading --%s flag: %w", PublishPortFlag, err)
	}

	if port < 0 || port > 65535 {
		return 0, fmt.Errorf("--%s must be between 0 and 65535, got %d", PublishPortFlag, port)
	}

	return port, nil
}

// ApplyPublishPort passes the value of PublishPortFlag to the client.
func ApplyPublishPort(flags *pflag.FlagSet, sc *safeClient.SafeClient) error {
	port, err := ReadPublishPort(flags)
	if err != nil {
		return err
	}

	sc.SetPublishPort(port)

	return nil
}

// ResolveClientPublicURL resolves publicURL against the client's kubeconfig server and publish port.
func ResolveClientPublicURL(sc *safeClient.SafeClient, publicURL string) (string, error) {
	endpoint := PublicEndpoint{Port: sc.PublishPort()}
	if config := sc.RESTConfig(); config != nil {
		endpoint.KubeServer = config.Host
	}

	return endpoint.Resolve(publicURL)
}

// PublicEndpoint turns status.publicURL into the address the client reaches the published endpoint at.
type PublicEndpoint struct {
	// KubeServer is the kubeconfig server address.
	KubeServer string
	// Port replaces the port of status.publicURL when it is not zero.
	Port int
}

// Resolve returns publicURL with Port, or with the kubeconfig server port when Port is zero,
// publicURL has no port and both name the same host. Otherwise publicURL is returned as is.
func (e PublicEndpoint) Resolve(publicURL string) (string, error) {
	if publicURL == "" {
		return publicURL, nil
	}

	parsed, err := url.Parse(publicURL)
	if err != nil {
		return "", fmt.Errorf("parse published endpoint URL %q: %w", publicURL, err)
	}

	if parsed.Hostname() == "" {
		return "", fmt.Errorf("published endpoint URL %q has no host", publicURL)
	}

	port := ""

	switch {
	case e.Port > 0:
		port = strconv.Itoa(e.Port)
	case parsed.Port() == "":
		port = e.kubeServerPort(parsed)
	}

	if port == "" {
		return publicURL, nil
	}

	parsed.Host = net.JoinHostPort(parsed.Hostname(), port)

	return parsed.String(), nil
}

func (e PublicEndpoint) kubeServerPort(public *url.URL) string {
	server := e.KubeServer
	if server == "" {
		return ""
	}

	if !strings.Contains(server, "://") {
		server = "https://" + server
	}

	parsed, err := url.Parse(server)
	if err != nil || !strings.EqualFold(parsed.Hostname(), public.Hostname()) {
		return ""
	}

	port := parsed.Port()
	if port == defaultPort(public.Scheme) {
		return ""
	}

	return port
}

func defaultPort(scheme string) string {
	if strings.EqualFold(scheme, "http") {
		return "80"
	}

	return "443"
}
