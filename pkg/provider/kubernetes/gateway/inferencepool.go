package gateway

import (
	"fmt"

	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/provider/kubernetes/k8s"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	inferencev1 "sigs.k8s.io/gateway-api-inference-extension/api/v1"
	gatev1 "sigs.k8s.io/gateway-api/apis/v1"
)

const kindInferencePool = "InferencePool"

// loadInferencePoolBackend builds the service of the InferencePool that a route references,
// with the servers transport of its endpoint picker, nil when no BackendTLSPolicy targets it.
// It records the status of the InferencePool and of the policies for the Gateway of the route.
func (p *Provider) loadInferencePoolBackend(gatewayName, gatewayNamespace, namespace, name string, route *gatev1.HTTPRoute, listener gatewayListener, statusReport *StatusReport) (*dynamic.Service, *dynamic.ServersTransport, *metav1.Condition) {
	backendNotFound := func(message string) *metav1.Condition {
		return &metav1.Condition{
			Type:               string(gatev1.RouteConditionResolvedRefs),
			Status:             metav1.ConditionFalse,
			ObservedGeneration: route.Generation,
			LastTransitionTime: metav1.Now(),
			Reason:             string(gatev1.RouteReasonBackendNotFound),
			Message:            fmt.Sprintf("Cannot load HTTPBackendRef %s/%s/%s/%s: %s", inferencev1.GroupName, kindInferencePool, namespace, name, message),
		}
	}

	pool, err := p.k8sClient.GetInferencePool(namespace, name)
	if err != nil {
		return nil, nil, backendNotFound(err.Error())
	}

	service, conditions := p.loadInferencePool(pool)
	statusReport.RecordInferencePoolStatus(ktypes.NamespacedName{Namespace: pool.Namespace, Name: pool.Name}, inferencev1.ParentStatus{
		ParentRef: inferencev1.ParentReference{
			Group:     new(inferencev1.Group(gatev1.GroupName)),
			Kind:      kindGateway,
			Name:      inferencev1.ObjectName(gatewayName),
			Namespace: inferencev1.Namespace(gatewayNamespace),
		},
		ControllerName: controllerName,
		Conditions:     conditions,
	})

	if service == nil {
		return nil, nil, backendNotFound("the InferencePool is not resolved, see its status")
	}

	picker := pool.Spec.EndpointPickerRef
	pickerService, err := p.k8sClient.GetService(namespace, string(picker.Name))
	if err != nil {
		return nil, nil, backendNotFound(err.Error())
	}

	// A policy can target a single port of the Service, by its name.
	port, _ := k8s.EndpointPickerServicePort(pickerService, picker.Port.Number)

	serversTransport, errCondition := p.loadBackendTLSPolicy(gatewayName, gatewayNamespace, namespace, pickerService.Name, port.Name, route, listener, statusReport)
	if errCondition != nil {
		return nil, nil, errCondition
	}

	return service, serversTransport, nil
}

// loadInferencePool builds the service of an InferencePool, and the conditions of the InferencePool for its parent Gateway.
// The service is nil when the InferencePool cannot be routed to.
func (p *Provider) loadInferencePool(pool *inferencev1.InferencePool) (*dynamic.Service, []metav1.Condition) {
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

	service, err := k8s.BuildInferencePoolService(p.k8sClient, pool, p.InferenceExtensionTimeout)
	if err != nil {
		resolvedRefs.Status = metav1.ConditionFalse
		resolvedRefs.Reason = string(inferencev1.InferencePoolReasonInvalidExtensionRef)
		resolvedRefs.Message = err.Error()

		return nil, []metav1.Condition{accepted, resolvedRefs}
	}

	return service, []metav1.Condition{accepted, resolvedRefs}
}
