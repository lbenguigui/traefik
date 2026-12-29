package k8s

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	ptypes "github.com/traefik/paerser/types"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	kclientset "k8s.io/client-go/kubernetes"
	inferencev1 "sigs.k8s.io/gateway-api-inference-extension/api/v1"
	inferenceclientset "sigs.k8s.io/gateway-api-inference-extension/client-go/clientset/versioned"
	inferencescheme "sigs.k8s.io/gateway-api-inference-extension/client-go/clientset/versioned/scheme"
	inferenceinformers "sigs.k8s.io/gateway-api-inference-extension/client-go/informers/externalversions"
)

// InferencePoolClient reads the resources that an InferencePool references.
type InferencePoolClient interface {
	// GetService returns the Service with the given namespace and name.
	GetService(namespace, name string) (*corev1.Service, error)
	// ListPods returns the pods of the given namespace matching the selector.
	ListPods(namespace string, selector labels.Selector) ([]*corev1.Pod, error)
}

// NewInferencePoolInformerFactory returns the informer factory of the InferencePools of the namespace.
// It fails when the InferencePools or the pods, which are their endpoints, cannot be listed.
func NewInferencePoolInformerFactory(ctx context.Context, csInference inferenceclientset.Interface, csKube kclientset.Interface, namespace string, resyncPeriod time.Duration) (inferenceinformers.SharedInformerFactory, error) {
	// The cache sync of the informers never ends without the CRD or the RBAC, which would stall every other resource.
	if _, err := csInference.InferenceV1().InferencePools(namespace).List(ctx, metav1.ListOptions{Limit: 1}); err != nil {
		return nil, fmt.Errorf("listing InferencePools (is the CRD installed and is Traefik allowed to list them?): %w", err)
	}
	if _, err := csKube.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{Limit: 1}); err != nil {
		return nil, fmt.Errorf("listing pods, needed by InferencePools: %w", err)
	}

	return inferenceinformers.NewSharedInformerFactoryWithOptions(csInference, resyncPeriod,
		inferenceinformers.WithNamespace(namespace),
		inferenceinformers.WithTransform(StripManagedFieldsAndSetGVK(inferencescheme.Scheme))), nil
}

// BuildInferencePoolService builds the service of an InferencePool, with its endpoint picker and its pods.
// The primary resource of its metadata is the InferencePool.
func BuildInferencePoolService(client InferencePoolClient, pool *inferencev1.InferencePool, pickerTimeout ptypes.Duration) (*dynamic.Service, error) {
	if pool.Spec.EndpointPickerRef == nil {
		return nil, errors.New("endpointPickerRef is required")
	}

	pickerService, address, err := resolveEndpointPicker(client, pool.Namespace, pool.Spec.EndpointPickerRef)
	if err != nil {
		return nil, err
	}

	matchLabels := make(labels.Set, len(pool.Spec.Selector.MatchLabels))
	for key, value := range pool.Spec.Selector.MatchLabels {
		matchLabels[string(key)] = string(value)
	}

	pods, err := client.ListPods(pool.Namespace, labels.SelectorFromSet(matchLabels))
	if err != nil {
		return nil, fmt.Errorf("listing InferencePool pods: %w", err)
	}

	scheme := "http"
	if pool.Spec.AppProtocol == inferencev1.AppProtocolH2C {
		scheme = "h2c"
	}

	var servers []dynamic.Server
	for _, pod := range pods {
		// A terminated pod keeps its IP in its status, which another pod can have since then.
		if pod.Status.PodIP == "" || pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			continue
		}

		for _, port := range pool.Spec.TargetPorts {
			servers = append(servers, dynamic.Server{
				URL: fmt.Sprintf("%s://%s", scheme, net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(int(port.Number)))),
				// The pods that are not ready are kept, because the endpoint picker may see them ready before Traefik does.
				// They are fenced for Traefik not to choose them by itself when the endpoint picker fails in FailOpen mode.
				Fenced: !isPodReady(pod),
			})
		}
	}

	slices.SortFunc(servers, func(a, b dynamic.Server) int {
		if c := strings.Compare(a.URL, b.URL); c != 0 || a.Fenced == b.Fenced {
			return c
		}
		if a.Fenced {
			return 1
		}
		return -1
	})

	// The load-balancer identifies a server by its URL, so two pods with the same IP are one server, fenced when both are.
	servers = slices.CompactFunc(servers, func(a, b dynamic.Server) bool {
		return a.URL == b.URL
	})

	return &dynamic.Service{
		InferencePool: &dynamic.InferencePool{
			EndpointPicker: dynamic.EndpointPicker{
				Address:     address,
				FailureMode: string(pool.Spec.EndpointPickerRef.FailureMode),
				Timeout:     pickerTimeout,
			},
			Servers: servers,
		},
		Metadata: NewServiceMetadata(
			dynamic.MakeKubernetesRef(pool, "/spec"),
			dynamic.MakeKubernetesRef(pickerService, "/spec"),
		),
	}, nil
}

func isPodReady(pod *corev1.Pod) bool {
	// A terminating pod can still be ready.
	if pod.DeletionTimestamp != nil {
		return false
	}

	return slices.ContainsFunc(pod.Status.Conditions, func(condition corev1.PodCondition) bool {
		return condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue
	})
}

// EndpointPickerServicePort returns the port of the endpoint picker Service with the given number.
// A UDP port can have the same number, and an empty protocol means TCP.
func EndpointPickerServicePort(service *corev1.Service, number inferencev1.PortNumber) (corev1.ServicePort, bool) {
	for _, port := range service.Spec.Ports {
		if port.Port == int32(number) && (port.Protocol == "" || port.Protocol == corev1.ProtocolTCP) {
			return port, true
		}
	}

	return corev1.ServicePort{}, false
}

// resolveEndpointPicker returns the Service that the endpoint picker reference targets, and its address: its cluster IP and port.
func resolveEndpointPicker(client InferencePoolClient, namespace string, ref *inferencev1.EndpointPickerRef) (*corev1.Service, string, error) {
	if ref.Group != nil && *ref.Group != "" && *ref.Group != "core" {
		return nil, "", fmt.Errorf("unsupported endpointPickerRef group %q", *ref.Group)
	}

	if ref.Kind != "" && ref.Kind != "Service" {
		return nil, "", fmt.Errorf("unsupported endpointPickerRef kind %q", ref.Kind)
	}

	if ref.Port == nil {
		return nil, "", errors.New("endpointPickerRef port is required")
	}

	service, err := client.GetService(namespace, string(ref.Name))
	if err != nil {
		return nil, "", fmt.Errorf("getting endpoint picker service %s/%s: %w", namespace, ref.Name, err)
	}

	if service.Spec.ClusterIP == "" || service.Spec.ClusterIP == corev1.ClusterIPNone {
		return nil, "", fmt.Errorf("endpoint picker service %s/%s has no cluster IP", namespace, ref.Name)
	}

	if _, ok := EndpointPickerServicePort(service, ref.Port.Number); !ok {
		return nil, "", fmt.Errorf("endpoint picker service %s/%s has no TCP port %d", namespace, ref.Name, ref.Port.Number)
	}

	return service, net.JoinHostPort(service.Spec.ClusterIP, strconv.Itoa(int(ref.Port.Number))), nil
}
