package gateway

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	inferencev1 "sigs.k8s.io/gateway-api-inference-extension/api/v1"
)

const (
	groupInference    = "inference.networking.k8s.io"
	kindInferencePool = "InferencePool"
)

// loadInferencePool builds the service configuration of an InferencePool, its endpoint picker and its pods,
// and the conditions of the InferencePool for its parent Gateway.
// The configuration is nil when the InferencePool cannot be routed to.
func (p *Provider) loadInferencePool(pool *inferencev1.InferencePool) (*dynamic.InferencePool, []metav1.Condition) {
	accepted := metav1.Condition{
		Type:               string(inferencev1.InferencePoolConditionAccepted),
		Status:             metav1.ConditionTrue,
		ObservedGeneration: pool.Generation,
		LastTransitionTime: metav1.Now(),
		Reason:             string(inferencev1.InferencePoolReasonAccepted),
	}
	resolvedRefs := metav1.Condition{
		Type:               string(inferencev1.InferencePoolConditionResolvedRefs),
		Status:             metav1.ConditionTrue,
		ObservedGeneration: pool.Generation,
		LastTransitionTime: metav1.Now(),
		Reason:             string(inferencev1.InferencePoolReasonResolvedRefs),
	}

	if pool.Spec.EndpointPickerRef == nil {
		accepted.Status = metav1.ConditionFalse
		accepted.Reason = string(inferencev1.InferencePoolReasonEndpointPickerRefMissing)
		accepted.Message = "Traefik requires an endpointPickerRef"
		resolvedRefs.Status = metav1.ConditionFalse
		resolvedRefs.Reason = string(inferencev1.InferencePoolReasonInvalidExtensionRef)
		resolvedRefs.Message = accepted.Message

		return nil, []metav1.Condition{accepted, resolvedRefs}
	}

	conf, err := p.loadInferencePoolConfiguration(pool)
	if err != nil {
		resolvedRefs.Status = metav1.ConditionFalse
		resolvedRefs.Reason = string(inferencev1.InferencePoolReasonInvalidExtensionRef)
		resolvedRefs.Message = err.Error()

		return nil, []metav1.Condition{accepted, resolvedRefs}
	}

	return conf, []metav1.Condition{accepted, resolvedRefs}
}

func (p *Provider) loadInferencePoolConfiguration(pool *inferencev1.InferencePool) (*dynamic.InferencePool, error) {
	address, err := p.endpointPickerAddress(pool.Namespace, pool.Spec.EndpointPickerRef)
	if err != nil {
		return nil, err
	}

	matchLabels := make(labels.Set, len(pool.Spec.Selector.MatchLabels))
	for key, value := range pool.Spec.Selector.MatchLabels {
		matchLabels[string(key)] = string(value)
	}

	pods, err := p.k8sClient.ListPods(pool.Namespace, labels.SelectorFromSet(matchLabels))
	if err != nil {
		return nil, fmt.Errorf("listing InferencePool pods: %w", err)
	}

	scheme := "http"
	if pool.Spec.AppProtocol == inferencev1.AppProtocolH2C {
		scheme = "h2c"
	}

	var servers []dynamic.Server
	for _, pod := range pods {
		// Readiness is left to the endpoint picker: filtering here too would only make Traefik
		// lag behind it, and reject the pods it picks as soon as they become ready.
		if pod.Status.PodIP == "" {
			continue
		}

		for _, port := range pool.Spec.TargetPorts {
			servers = append(servers, dynamic.Server{
				URL: fmt.Sprintf("%s://%s", scheme, net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(port.Number)))),
			})
		}
	}

	slices.SortFunc(servers, func(a, b dynamic.Server) int {
		return strings.Compare(a.URL, b.URL)
	})

	return &dynamic.InferencePool{
		EndpointPicker: dynamic.EndpointPicker{
			Address:     address,
			FailureMode: string(pool.Spec.EndpointPickerRef.FailureMode),
		},
		Servers: servers,
	}, nil
}

// endpointPickerAddress resolves the endpoint picker reference to the cluster IP and port of its Service.
func (p *Provider) endpointPickerAddress(namespace string, ref *inferencev1.EndpointPickerRef) (string, error) {
	if ref.Group != nil && *ref.Group != "" && *ref.Group != groupCore {
		return "", fmt.Errorf("unsupported endpointPickerRef group %q", *ref.Group)
	}

	if ref.Kind != "" && ref.Kind != kindService {
		return "", fmt.Errorf("unsupported endpointPickerRef kind %q", ref.Kind)
	}

	if ref.Port == nil {
		return "", errors.New("endpointPickerRef port is required")
	}

	service, err := p.k8sClient.GetService(namespace, string(ref.Name))
	if err != nil {
		return "", fmt.Errorf("getting endpoint picker service %s/%s: %w", namespace, ref.Name, err)
	}

	if service.Spec.ClusterIP == "" || service.Spec.ClusterIP == corev1.ClusterIPNone {
		return "", fmt.Errorf("endpoint picker service %s/%s has no cluster IP", namespace, ref.Name)
	}

	return net.JoinHostPort(service.Spec.ClusterIP, strconv.Itoa(int(ref.Port.Number))), nil
}
