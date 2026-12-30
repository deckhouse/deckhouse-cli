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
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// ErrClassic indicates a leader with Module v2 disabled.
var ErrClassic = errors.New("Deckhouse uses the classic module engine")

// LeaderClient follows the controller leader for one command invocation.
type LeaderClient struct {
	config *rest.Config
	kubeCl kubernetes.Interface
	leader *corev1.Pod
	api    *Client
}

func NewLeaderClient(config *rest.Config, kubeCl kubernetes.Interface) *LeaderClient {
	return &LeaderClient{config: config, kubeCl: kubeCl}
}

// Reset drops a stale transport after a failed request.
func (s *LeaderClient) Reset() {
	s.leader, s.api = nil, nil
}

// Client rechecks leadership on each refresh. Reuse the transport and serving CA
// only while the same pod serves the same address.
func (s *LeaderClient) Client(ctx context.Context) (*Client, error) {
	pod, err := LeaderPod(ctx, s.kubeCl)
	if err != nil {
		return nil, fmt.Errorf("find Deckhouse leader: %w", err)
	}

	if s.leader != nil && pod.UID == s.leader.UID && pod.Name == s.leader.Name && pod.Status.PodIP == s.leader.Status.PodIP {
		return s.api, nil
	}

	enabled, err := ModuleV2Enabled(pod)
	if err != nil {
		return nil, fmt.Errorf("detect module engine: %w", err)
	}

	if !enabled {
		return nil, ErrClassic
	}

	client, err := NewForPod(ctx, s.config, s.kubeCl, pod)
	if err != nil {
		return nil, fmt.Errorf("connect to Deckhouse leader: %w", err)
	}

	s.leader, s.api = pod, client

	return client, nil
}
