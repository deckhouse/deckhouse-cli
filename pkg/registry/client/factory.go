/*
Copyright 2025 Flant JSC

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

package client

import (
	"time"

	"github.com/google/go-containerregistry/pkg/authn"

	"github.com/deckhouse/deckhouse/pkg/log"
	"github.com/deckhouse/deckhouse/pkg/registry"
	regclient "github.com/deckhouse/deckhouse/pkg/registry/client"
)

// Config describes a registry connection. An explicit keychain takes
// precedence over Auth. A negative timeout keeps the client's default.
type Config struct {
	Insecure      bool
	SkipTLSVerify bool
	Timeout       time.Duration
	Auth          authn.Authenticator
	Keychain      authn.Keychain
	Logger        *log.Logger
}

// Factory scopes a registry client to the supplied host or repository.
type Factory func(root string, config Config) registry.Client

func Connect(root string, config Config) registry.Client {
	opts := []regclient.Option{
		regclient.WithInsecure(config.Insecure),
		regclient.WithTLSSkipVerify(config.SkipTLSVerify),
	}
	if config.Logger != nil {
		opts = append(opts, regclient.WithLogger(config.Logger))
	}

	if config.Timeout >= 0 {
		opts = append(opts, regclient.WithTimeout(config.Timeout))
	}

	if config.Keychain != nil {
		opts = append(opts, regclient.WithKeychain(config.Keychain))
	} else {
		opts = append(opts, regclient.WithAuth(config.Auth))
	}

	return NewFromOptions(root, opts...)
}

// Fixed uses a preconfigured root for the whole command, including access checks.
func Fixed(root registry.Client) Factory {
	return func(string, Config) registry.Client { return root }
}
