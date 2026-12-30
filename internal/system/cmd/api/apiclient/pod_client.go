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
	"net"
	"net/url"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	addonOperatorListenAddressEnv = "ADDON_OPERATOR_LISTEN_ADDRESS"
	// protectedControllerAPIEnv carries the enableProtectedControllerAPI setting of the deckhouse module.
	protectedControllerAPIEnv = "DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API"
	moduleV2Env               = "DECKHOUSE_ENABLE_MODULE_V2"
	// defaultControllerAPIPort is the API port of a controller container that declares no "self" port.
	defaultControllerAPIPort = 4222
	// controllerAPIServingCAConfigMapName names the ConfigMap that publishes the CA
	// of the controller's serving certificate.
	controllerAPIServingCAConfigMapName = "kube-rbac-proxy-ca.crt"
)

// NewForPod creates a controller API client for the selected Pod.
// The controller container of the Pod selects the transport:
//   - a protected API is reached over HTTPS at the Pod IP with the kubeconfig identity;
//   - an unprotected API is reached over plain HTTP through pods/proxy.
//
// Connection and authorization failures never switch transports.
func NewForPod(
	ctx context.Context,
	config *rest.Config,
	kubeCl kubernetes.Interface,
	pod *corev1.Pod,
) (*Client, error) {
	if config == nil {
		return nil, errors.New("kubeconfig REST configuration is required")
	}

	controller, err := controllerContainer(pod)
	if err != nil {
		return nil, err
	}

	protected, err := controllerFlag(pod, controller, protectedControllerAPIEnv)
	if err != nil {
		return nil, err
	}

	if err := requirePodIPListener(pod, controller); err != nil {
		return nil, err
	}

	if !protected {
		proxy, err := NewProxyTransport(config, kubeCl, pod)
		if err != nil {
			return nil, err
		}

		return New(proxy), nil
	}

	// pods/proxy cannot reach a protected API: the API server sends plain HTTP
	// to the Pod and does not forward the caller's credentials.
	endpoint, err := protectedControllerAPIEndpoint(pod, controller)
	if err != nil {
		return nil, err
	}

	caPEM, err := loadControllerAPIServingCA(ctx, kubeCl)
	if err != nil {
		return nil, err
	}

	protectedTransport, err := NewProtectedTransport(config, endpoint, caPEM)
	if err != nil {
		return nil, fmt.Errorf("configure controller API access for pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}

	return New(protectedTransport), nil
}

// controllerContainer returns the controller container of the Pod.
func controllerContainer(pod *corev1.Pod) (*corev1.Container, error) {
	if pod == nil {
		return nil, errors.New("controller pod is required")
	}

	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == ContainerName {
			return &pod.Spec.Containers[i], nil
		}
	}

	return nil, fmt.Errorf("pod %s/%s has no %q container", pod.Namespace, pod.Name, ContainerName)
}

// ModuleV2Enabled reports which module engine runs in the selected controller pod.
func ModuleV2Enabled(pod *corev1.Pod) (bool, error) {
	controller, err := controllerContainer(pod)
	if err != nil {
		return false, err
	}

	return controllerFlag(pod, controller, moduleV2Env)
}

// Missing flags are disabled. An unresolved value cannot safely select a transport or engine.
func controllerFlag(pod *corev1.Pod, controller *corev1.Container, name string) (bool, error) {
	for _, env := range controller.Env {
		if env.Name != name {
			continue
		}

		if env.ValueFrom == nil {
			switch env.Value {
			case "true":
				return true, nil
			case "false", "":
				return false, nil
			}
		}

		return false, fmt.Errorf("pod %s/%s has an unsupported %s configuration", pod.Namespace, pod.Name, name)
	}

	return false, nil
}

// requirePodIPListener checks that the controller API listens on the Pod IP.
// A loopback listener, as in the bootstrap Pod of the installer, is not reachable from outside the Pod.
// Unknown configurations must not silently select a transport.
func requirePodIPListener(pod *corev1.Pod, controller *corev1.Container) error {
	for _, env := range controller.Env {
		if env.Name != addonOperatorListenAddressEnv {
			continue
		}

		if env.ValueFrom == nil && env.Value == "127.0.0.1" {
			return fmt.Errorf("pod %s/%s: controller API listens on loopback only, as in the bootstrap Pod; it is not reachable yet", pod.Namespace, pod.Name)
		}

		if env.Value == "" && env.ValueFrom != nil {
			fieldRef := env.ValueFrom.FieldRef
			if fieldRef != nil && fieldRef.FieldPath == "status.podIP" {
				return nil
			}
		}

		return fmt.Errorf("pod %s/%s has an unsupported %s configuration", pod.Namespace, pod.Name, addonOperatorListenAddressEnv)
	}

	return fmt.Errorf("pod %s/%s does not declare %s", pod.Namespace, pod.Name, addonOperatorListenAddressEnv)
}

// protectedControllerAPIEndpoint returns the HTTPS origin of the protected controller API:
// the Pod IP and the "self" port of the controller container.
// Ports of other containers never serve the controller API.
func protectedControllerAPIEndpoint(pod *corev1.Pod, controller *corev1.Container) (string, error) {
	if net.ParseIP(pod.Status.PodIP) == nil {
		return "", fmt.Errorf("pod %s/%s has no valid Pod IP for the protected controller API", pod.Namespace, pod.Name)
	}

	apiPort := int32(defaultControllerAPIPort)

	for _, port := range controller.Ports {
		if port.Name != selfPortName {
			continue
		}

		if port.ContainerPort < 1 || port.ContainerPort > 65535 || (port.Protocol != "" && port.Protocol != corev1.ProtocolTCP) {
			return "", fmt.Errorf("pod %s/%s: the %q port of the controller must be TCP in range 1-65535", pod.Namespace, pod.Name, selfPortName)
		}

		apiPort = port.ContainerPort

		break
	}

	endpoint := url.URL{
		Scheme: "https",
		Host:   net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(apiPort))),
	}

	return endpoint.String(), nil
}

func loadControllerAPIServingCA(ctx context.Context, kubeCl kubernetes.Interface) ([]byte, error) {
	configMap, err := kubeCl.CoreV1().ConfigMaps(Namespace).Get(ctx, controllerAPIServingCAConfigMapName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read the serving CA of the protected controller API from ConfigMap %s/%s: %w", Namespace, controllerAPIServingCAConfigMapName, err)
	}

	caPEM := configMap.Data["ca.crt"]
	if caPEM == "" {
		return nil, fmt.Errorf("ConfigMap %s/%s has no serving CA in ca.crt", Namespace, controllerAPIServingCAConfigMapName)
	}

	return []byte(caPEM), nil
}
