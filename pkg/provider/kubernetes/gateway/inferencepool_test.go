package gateway

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	ptypes "github.com/traefik/paerser/types"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/types"
	corev1 "k8s.io/api/core/v1"
	kerror "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	inferencev1 "sigs.k8s.io/gateway-api-inference-extension/api/v1"
	inferencefake "sigs.k8s.io/gateway-api-inference-extension/client-go/clientset/versioned/fake"
	gatev1 "sigs.k8s.io/gateway-api/apis/v1"
)

func TestLoadHTTPRoutes_InferencePool(t *testing.T) {
	newPool := func(mutate func(spec *inferencev1.InferencePoolSpec)) *inferencev1.InferencePool {
		pool := &inferencev1.InferencePool{
			Name:      "vllm-pool",
			Namespace: "default",
			Spec: inferencev1.InferencePoolSpec{
				Selector:    inferencev1.LabelSelector{MatchLabels: map[inferencev1.LabelKey]inferencev1.LabelValue{"app": "vllm"}},
				TargetPorts: []inferencev1.Port{{Number: 8000}},
				EndpointPickerRef: &inferencev1.EndpointPickerRef{
					Name:        "vllm-epp",
					Port:        &inferencev1.Port{Number: 9002},
					FailureMode: inferencev1.EndpointPickerFailOpen,
				},
			},
		}
		if mutate != nil {
			mutate(&pool.Spec)
		}
		return pool
	}

	testCases := []struct {
		desc     string
		pools    []runtime.Object
		expected *dynamic.InferencePool
		// backendRequestTimeout is the timeouts.backendRequest of the route rule.
		backendRequestTimeout gatev1.Duration
		// expectedConditions are the conditions of the InferencePool for my-gateway, as "Type/Status/Reason".
		expectedConditions []string
	}{
		{
			desc:  "pods of the pool selector with an IP, fenced when not ready, picker resolved to its cluster IP",
			pools: []runtime.Object{newPool(nil)},
			expected: &dynamic.InferencePool{
				EndpointPicker: dynamic.EndpointPicker{Address: "10.96.0.42:9002", Timeout: ptypes.Duration(time.Minute), FailureMode: dynamic.EndpointPickerFailOpen},
				Servers: []dynamic.Server{
					{URL: "http://10.10.0.1:8000"},
					{URL: "http://10.10.0.2:8000"},
					{URL: "http://10.10.0.3:8000", Fenced: true},
				},
			},
			expectedConditions: []string{"Accepted/True/Accepted", "ResolvedRefs/True/ResolvedRefs"},
		},
		{
			desc: "h2c pool with two target ports",
			pools: []runtime.Object{newPool(func(spec *inferencev1.InferencePoolSpec) {
				spec.AppProtocol = inferencev1.AppProtocolH2C
				spec.TargetPorts = []inferencev1.Port{{Number: 8000}, {Number: 8001}}
				spec.EndpointPickerRef.FailureMode = ""
			})},
			expected: &dynamic.InferencePool{
				EndpointPicker: dynamic.EndpointPicker{Address: "10.96.0.42:9002", Timeout: ptypes.Duration(time.Minute)},
				Servers: []dynamic.Server{
					{URL: "h2c://10.10.0.1:8000"},
					{URL: "h2c://10.10.0.1:8001"},
					{URL: "h2c://10.10.0.2:8000"},
					{URL: "h2c://10.10.0.2:8001"},
					{URL: "h2c://10.10.0.3:8000", Fenced: true},
					{URL: "h2c://10.10.0.3:8001", Fenced: true},
				},
			},
			expectedConditions: []string{"Accepted/True/Accepted", "ResolvedRefs/True/ResolvedRefs"},
		},
		{
			desc:                  "backend request timeout",
			pools:                 []runtime.Object{newPool(nil)},
			backendRequestTimeout: "42s",
			expected: &dynamic.InferencePool{
				EndpointPicker: dynamic.EndpointPicker{Address: "10.96.0.42:9002", Timeout: ptypes.Duration(time.Minute), FailureMode: dynamic.EndpointPickerFailOpen},
				Servers: []dynamic.Server{
					{URL: "http://10.10.0.1:8000"},
					{URL: "http://10.10.0.2:8000"},
					{URL: "http://10.10.0.3:8000", Fenced: true},
				},
			},
			expectedConditions: []string{"Accepted/True/Accepted", "ResolvedRefs/True/ResolvedRefs"},
		},
		{
			desc: "unknown endpoint picker service",
			pools: []runtime.Object{newPool(func(spec *inferencev1.InferencePoolSpec) {
				spec.EndpointPickerRef.Name = "unknown"
			})},
			expectedConditions: []string{"Accepted/True/Accepted", "ResolvedRefs/False/InvalidExtensionRef"},
		},
		{
			desc: "unknown endpoint picker port",
			pools: []runtime.Object{newPool(func(spec *inferencev1.InferencePoolSpec) {
				spec.EndpointPickerRef.Port.Number = 9003
			})},
			expectedConditions: []string{"Accepted/True/Accepted", "ResolvedRefs/False/InvalidExtensionRef"},
		},
		{
			desc: "missing endpoint picker reference",
			pools: []runtime.Object{newPool(func(spec *inferencev1.InferencePoolSpec) {
				spec.EndpointPickerRef = nil
			})},
			expectedConditions: []string{"Accepted/False/EndpointPickerRefMissing", "ResolvedRefs/False/InvalidExtensionRef"},
		},
		{
			desc: "missing InferencePool",
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			k8sObjects, gwObjects := readResources(t, []string{"httproute/inferencepool.yml"})
			// The fixture parser does not support Pods.
			k8sObjects = append(k8sObjects,
				newPod("vllm-1", "vllm", "10.10.0.1", true),
				newPod("vllm-2", "vllm", "10.10.0.2", true),
				newPod("vllm-not-ready", "vllm", "10.10.0.3", false),
				newPod("vllm-pending", "vllm", "", false),
				newPod("other", "other", "10.10.0.4", true),
			)

			if test.backendRequestTimeout != "" {
				for _, object := range gwObjects {
					if route, ok := object.(*gatev1.HTTPRoute); ok {
						route.Spec.Rules[0].Timeouts = &gatev1.HTTPRouteTimeouts{BackendRequest: &test.backendRequestTimeout}
					}
				}
			}

			client := NewClient(&Provider{}, kubefake.NewClientset(k8sObjects...), newGatewaySimpleClientSet(t, gwObjects...)).
				WithInference(inferencefake.NewClientset(test.pools...))

			eventCh, err := client.WatchAll(t.Context(), nil, make(chan struct{}))
			require.NoError(t, err)
			<-eventCh

			p := Provider{
				EntryPoints:               map[string]Entrypoint{"web": {Address: ":80"}},
				InferenceExtension:        true,
				InferenceExtensionTimeout: ptypes.Duration(time.Minute),
				k8sClient:                 client,
			}

			conf, statusReport, err := p.BuildConfiguration(t.Context())
			require.NoError(t, err)

			poolStatus := statusReport.inferencePools[ktypes.NamespacedName{Namespace: "default", Name: "vllm-pool"}]
			if test.expectedConditions == nil {
				assert.Empty(t, poolStatus)
			} else {
				require.Len(t, poolStatus, 1)
				assert.Equal(t, inferencev1.ObjectName("my-gateway"), poolStatus[0].ParentRef.Name)
				assert.Equal(t, inferencev1.Namespace("default"), poolStatus[0].ParentRef.Namespace)

				var conditions []string
				for _, condition := range poolStatus[0].Conditions {
					conditions = append(conditions, fmt.Sprintf("%s/%s/%s", condition.Type, condition.Status, condition.Reason))
				}
				assert.Equal(t, test.expectedConditions, conditions)
			}

			var pools []*dynamic.InferencePool
			for name, service := range conf.HTTP.Services {
				if service.InferencePool != nil {
					if test.backendRequestTimeout != "" {
						test.expected.ServersTransport = name

						require.Contains(t, conf.HTTP.ServersTransports, name)
						assert.Equal(t, ptypes.Duration(42*time.Second), conf.HTTP.ServersTransports[name].ForwardingTimeouts.ResponseHeaderTimeout)
					}

					pools = append(pools, service.InferencePool)
					assert.Equal(t, &dynamic.KubernetesRef{Group: inferencev1.GroupName, Version: "v1", Kind: "InferencePool", Namespace: "default", Name: "vllm-pool"}, service.Metadata.Kubernetes.Primary)
				}
			}

			if test.expected == nil {
				assert.Empty(t, pools)
				return
			}

			require.Len(t, pools, 1)
			assert.Equal(t, test.expected, pools[0])
		})
	}
}

func TestLoadHTTPRoutes_InferencePool_endpointPickerTLSPolicy(t *testing.T) {
	testCases := []struct {
		desc        string
		service     gatev1.ObjectName
		sectionName gatev1.SectionName
		configMap   gatev1.ObjectName
		// ports replaces the ports of the endpoint picker Service.
		ports []corev1.ServicePort
		// expectedTransport is nil when the certificate of the endpoint picker is not verified.
		expectedTransport *dynamic.ServersTransport
		// expectedAccepted is the Accepted condition of the policy, empty when the policy does not apply.
		expectedAccepted metav1.ConditionStatus
		expectedNoRoute  bool
	}{
		{
			desc:              "policy on the endpoint picker Service",
			service:           "vllm-epp",
			configMap:         "epp-ca",
			expectedTransport: &dynamic.ServersTransport{ServerName: "epp.example.com", RootCAs: []types.FileOrContent{"CA"}},
			expectedAccepted:  metav1.ConditionTrue,
		},
		{
			desc:              "policy on the endpoint picker port",
			service:           "vllm-epp",
			sectionName:       "grpc",
			configMap:         "epp-ca",
			expectedTransport: &dynamic.ServersTransport{ServerName: "epp.example.com", RootCAs: []types.FileOrContent{"CA"}},
			expectedAccepted:  metav1.ConditionTrue,
		},
		{
			desc:        "policy on the endpoint picker port, before a UDP port with the same number",
			service:     "vllm-epp",
			sectionName: "grpc",
			configMap:   "epp-ca",
			ports: []corev1.ServicePort{
				{Name: "grpc", Port: 9002},
				{Name: "udp", Port: 9002, Protocol: corev1.ProtocolUDP},
			},
			expectedTransport: &dynamic.ServersTransport{ServerName: "epp.example.com", RootCAs: []types.FileOrContent{"CA"}},
			expectedAccepted:  metav1.ConditionTrue,
		},
		{
			desc:        "policy on the endpoint picker port, after a UDP port with the same number",
			service:     "vllm-epp",
			sectionName: "grpc",
			configMap:   "epp-ca",
			ports: []corev1.ServicePort{
				{Name: "udp", Port: 9002, Protocol: corev1.ProtocolUDP},
				{Name: "grpc", Port: 9002, Protocol: corev1.ProtocolTCP},
			},
			expectedTransport: &dynamic.ServersTransport{ServerName: "epp.example.com", RootCAs: []types.FileOrContent{"CA"}},
			expectedAccepted:  metav1.ConditionTrue,
		},
		{
			desc:        "policy on another port",
			service:     "vllm-epp",
			sectionName: "metrics",
			configMap:   "epp-ca",
		},
		{
			desc:      "policy on another Service",
			service:   "other",
			configMap: "epp-ca",
		},
		{
			desc:             "missing CA does not fall back to an unverified connection",
			service:          "vllm-epp",
			configMap:        "unknown",
			expectedAccepted: metav1.ConditionFalse,
			expectedNoRoute:  true,
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			k8sObjects, gwObjects := readResources(t, []string{"httproute/inferencepool.yml"})
			if test.ports != nil {
				for _, object := range k8sObjects {
					if service, ok := object.(*corev1.Service); ok {
						service.Spec.Ports = test.ports
					}
				}
			}
			k8sObjects = append(k8sObjects, &corev1.ConfigMap{Name: "epp-ca", Namespace: "default", Data: map[string]string{"ca.crt": "CA"}})

			targetRef := gatev1.LocalPolicyTargetReferenceWithSectionName{Kind: "Service", Name: test.service}
			if test.sectionName != "" {
				targetRef.SectionName = &test.sectionName
			}
			gwObjects = append(gwObjects, &gatev1.BackendTLSPolicy{
				Name:      "epp",
				Namespace: "default",
				Spec: gatev1.BackendTLSPolicySpec{
					TargetRefs: []gatev1.LocalPolicyTargetReferenceWithSectionName{targetRef},
					Validation: gatev1.BackendTLSPolicyValidation{
						Hostname:          "epp.example.com",
						CACertificateRefs: []gatev1.LocalObjectReference{{Kind: "ConfigMap", Name: test.configMap}},
					},
				},
			})

			pool := &inferencev1.InferencePool{
				Name:      "vllm-pool",
				Namespace: "default",
				Spec: inferencev1.InferencePoolSpec{
					Selector:          inferencev1.LabelSelector{MatchLabels: map[inferencev1.LabelKey]inferencev1.LabelValue{"app": "vllm"}},
					TargetPorts:       []inferencev1.Port{{Number: 8000}},
					EndpointPickerRef: &inferencev1.EndpointPickerRef{Name: "vllm-epp", Port: &inferencev1.Port{Number: 9002}},
				},
			}

			client := NewClient(&Provider{}, kubefake.NewClientset(k8sObjects...), newGatewaySimpleClientSet(t, gwObjects...)).
				WithInference(inferencefake.NewClientset(pool))

			eventCh, err := client.WatchAll(t.Context(), nil, make(chan struct{}))
			require.NoError(t, err)
			<-eventCh

			p := Provider{
				EntryPoints:        map[string]Entrypoint{"web": {Address: ":80"}},
				InferenceExtension: true,
				k8sClient:          client,
			}

			conf, statusReport, err := p.BuildConfiguration(t.Context())
			require.NoError(t, err)

			ancestors := statusReport.backendTLSPolicies[ktypes.NamespacedName{Namespace: "default", Name: "epp"}].Ancestors
			if test.expectedAccepted == "" {
				assert.Empty(t, ancestors)
			} else {
				require.Len(t, ancestors, 1)
				assert.Equal(t, gatev1.ObjectName("my-gateway"), ancestors[0].AncestorRef.Name)
				assert.True(t, meta.IsStatusConditionPresentAndEqual(ancestors[0].Conditions, string(gatev1.PolicyConditionAccepted), test.expectedAccepted))
			}

			var pools []*dynamic.InferencePool
			for _, service := range conf.HTTP.Services {
				if service.InferencePool != nil {
					pools = append(pools, service.InferencePool)
				}
			}

			if test.expectedNoRoute {
				assert.Empty(t, pools)
				return
			}

			require.Len(t, pools, 1)
			assert.Empty(t, pools[0].ServersTransport)

			if test.expectedTransport == nil {
				assert.Empty(t, pools[0].EndpointPicker.ServersTransport)
				assert.Empty(t, conf.HTTP.ServersTransports)
				return
			}

			transport := conf.HTTP.ServersTransports[pools[0].EndpointPicker.ServersTransport]
			require.NotNil(t, transport)
			assert.Equal(t, test.expectedTransport.ServerName, transport.ServerName)
			assert.Equal(t, test.expectedTransport.RootCAs, transport.RootCAs)
			assert.False(t, transport.InsecureSkipVerify)
		})
	}
}

func TestLoadHTTPRoutes_InferencePool_extensionDisabled(t *testing.T) {
	testCases := []struct {
		desc             string
		register         bool
		expectedServices []string
		expectedReason   gatev1.RouteConditionReason
	}{
		{
			desc:           "unknown backend kind",
			expectedReason: gatev1.RouteReasonInvalidKind,
		},
		{
			desc:             "registered backend function",
			register:         true,
			expectedServices: []string{"registered"},
			expectedReason:   gatev1.RouteReasonResolvedRefs,
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			k8sObjects, gwObjects := readResources(t, []string{"httproute/inferencepool.yml"})
			client := NewClient(&Provider{}, kubefake.NewClientset(k8sObjects...), newGatewaySimpleClientSet(t, gwObjects...))

			eventCh, err := client.WatchAll(t.Context(), nil, make(chan struct{}))
			require.NoError(t, err)
			<-eventCh

			p := Provider{
				EntryPoints: map[string]Entrypoint{"web": {Address: ":80"}},
				k8sClient:   client,
			}
			if test.register {
				p.RegisterBackendFuncs(inferencev1.GroupName, kindInferencePool, func(string, string) (string, *dynamic.Service, error) {
					return "registered", &dynamic.Service{}, nil
				})
			}

			conf, statusReport, err := p.BuildConfiguration(t.Context())
			require.NoError(t, err)

			for _, name := range test.expectedServices {
				assert.Contains(t, conf.HTTP.Services, name)
			}

			parents := statusReport.httpRoutes[ktypes.NamespacedName{Namespace: "default", Name: "llm"}].Parents
			require.Len(t, parents, 1)
			condition := meta.FindStatusCondition(parents[0].Conditions, string(gatev1.RouteConditionResolvedRefs))
			require.NotNil(t, condition)
			assert.Equal(t, string(test.expectedReason), condition.Reason)
		})
	}
}

func newPod(name, app, ip string, ready bool) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}

	return &corev1.Pod{
		Name:      name,
		Namespace: "default",
		Labels:    map[string]string{"app": app},
		Status: corev1.PodStatus{
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}},
		},
	}
}

func TestClient_UpdateInferencePoolStatuses(t *testing.T) {
	parent := func(gateway string, controller inferencev1.ControllerName) inferencev1.ParentStatus {
		return inferencev1.ParentStatus{
			ParentRef:      inferencev1.ParentReference{Kind: kindGateway, Name: inferencev1.ObjectName(gateway), Namespace: "default"},
			ControllerName: controller,
			Conditions: []metav1.Condition{{
				Type:               string(inferencev1.InferencePoolConditionAccepted),
				Status:             metav1.ConditionTrue,
				Reason:             string(inferencev1.InferencePoolReasonAccepted),
				LastTransitionTime: metav1.Now(),
			}},
		}
	}

	pool := &inferencev1.InferencePool{
		Name:      "vllm-pool",
		Namespace: "default",
		Status: inferencev1.InferencePoolStatus{Parents: []inferencev1.ParentStatus{
			parent("other", "example.com/other-controller"),
			parent("other-instance", controllerName),
		}},
	}
	poolName := ktypes.NamespacedName{Namespace: "default", Name: "vllm-pool"}

	// The status updates of NewClientset are not applied.
	inferenceClient := inferencefake.NewSimpleClientset(pool)
	client := NewClient(&Provider{}, kubefake.NewClientset(), newGatewaySimpleClientSet(t)).WithInference(inferenceClient)

	eventCh, err := client.WatchAll(t.Context(), nil, make(chan struct{}))
	require.NoError(t, err)
	<-eventCh

	managed := []gatewayWithListeners{{gateway: &gatev1.Gateway{Name: "my-gateway", Namespace: "default"}}}

	parentNames := func() []string {
		current, err := inferenceClient.InferenceV1().InferencePools("default").Get(t.Context(), "vllm-pool", metav1.GetOptions{})
		require.NoError(t, err)

		var names []string
		for _, p := range current.Status.Parents {
			names = append(names, string(p.ParentRef.Name))
		}
		return names
	}

	client.UpdateInferencePoolStatuses(t.Context(), map[ktypes.NamespacedName][]inferencev1.ParentStatus{
		poolName: {parent("my-gateway", controllerName)},
	}, managed)
	assert.Equal(t, []string{"other", "other-instance", "my-gateway"}, parentNames())

	// Once the informer has seen the update, the same statuses must not be written again.
	require.Eventually(t, func() bool {
		current, err := client.GetInferencePool("default", "vllm-pool")
		return err == nil && len(current.Status.Parents) == 3 && current.Status.Parents[2].ParentRef.Name == "my-gateway"
	}, 5*time.Second, 10*time.Millisecond)

	updates := len(inferenceClient.Actions())
	client.UpdateInferencePoolStatuses(t.Context(), map[ktypes.NamespacedName][]inferencev1.ParentStatus{
		poolName: {parent("my-gateway", controllerName)},
	}, managed)
	assert.Len(t, inferenceClient.Actions(), updates)

	// Another Traefik instance, which manages the Gateway of another parent, must not write anything either.
	client.UpdateInferencePoolStatuses(t.Context(), map[ktypes.NamespacedName][]inferencev1.ParentStatus{
		poolName: {parent("other-instance", controllerName)},
	}, []gatewayWithListeners{{gateway: &gatev1.Gateway{Name: "other-instance", Namespace: "default"}}})
	assert.Len(t, inferenceClient.Actions(), updates)

	// An InferencePool no longer referenced loses the parents of the managed Gateways only.
	client.UpdateInferencePoolStatuses(t.Context(), nil, managed)
	assert.Equal(t, []string{"other", "other-instance"}, parentNames())
}

func TestClient_WatchAll_InferencePoolListError(t *testing.T) {
	testCases := []struct {
		desc        string
		resource    string
		err         error
		expectedErr string
	}{
		{
			desc:        "missing InferencePool CRD",
			resource:    "inferencepools",
			err:         kerror.NewNotFound(inferencev1.Resource("inferencepools"), ""),
			expectedErr: "listing InferencePools (is the CRD installed and is Traefik allowed to list them?)",
		},
		{
			desc:        "missing InferencePool permission",
			resource:    "inferencepools",
			err:         kerror.NewForbidden(inferencev1.Resource("inferencepools"), "", errors.New("RBAC denied")),
			expectedErr: "listing InferencePools (is the CRD installed and is Traefik allowed to list them?)",
		},
		{
			desc:        "missing pod permission",
			resource:    "pods",
			err:         kerror.NewForbidden(corev1.Resource("pods"), "", errors.New("RBAC denied")),
			expectedErr: "listing pods, needed by InferencePools",
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			listErr := test.err
			// Each clientset only gets the calls for its own resources, so the same reactor fits both.
			failList := func(ktesting.Action) (bool, runtime.Object, error) {
				return listErr != nil, nil, listErr
			}

			csKube := kubefake.NewClientset()
			csKube.PrependReactor("list", test.resource, failList)
			csInference := inferencefake.NewClientset(&inferencev1.InferencePool{Name: "vllm-pool", Namespace: "default"})
			csInference.PrependReactor("list", test.resource, failList)

			client := NewClient(&Provider{}, csKube, newGatewaySimpleClientSet(t)).WithInference(csInference)

			_, err := client.WatchAll(t.Context(), nil, t.Context().Done())
			require.ErrorIs(t, err, test.err)
			require.ErrorContains(t, err, test.expectedErr)

			// The provider retries with the same client, which must recover once the CRD or the RBAC is there.
			listErr = nil

			eventCh, err := client.WatchAll(t.Context(), nil, t.Context().Done())
			require.NoError(t, err)
			<-eventCh

			_, err = client.GetInferencePool("default", "vllm-pool")
			require.NoError(t, err)
		})
	}
}

func TestClient_WatchAll_podEvent(t *testing.T) {
	csKube := kubefake.NewClientset()
	client := NewClient(&Provider{}, csKube, newGatewaySimpleClientSet(t)).WithInference(inferencefake.NewClientset())

	eventCh, err := client.WatchAll(t.Context(), nil, t.Context().Done())
	require.NoError(t, err)

	// The fake clientset loses the pods created between the list and the watch of the informer, hence the several pods.
	var created int
	require.Eventually(t, func() bool {
		created++
		_, err := csKube.CoreV1().Pods("default").Create(t.Context(), newPod(fmt.Sprintf("vllm-%d", created), "vllm", "10.10.0.1", true), metav1.CreateOptions{})
		if err != nil {
			return false
		}

		select {
		case event := <-eventCh:
			_, ok := event.(*corev1.Pod)
			return ok
		default:
			return false
		}
	}, 5*time.Second, 10*time.Millisecond)
}

func TestStatusReport_Flush_InferencePool(t *testing.T) {
	// The status updates of NewClientset are not applied.
	inferenceClient := inferencefake.NewSimpleClientset(&inferencev1.InferencePool{Name: "vllm-pool", Namespace: "default"})
	client := NewClient(&Provider{}, kubefake.NewClientset(), newGatewaySimpleClientSet(t)).WithInference(inferenceClient)

	eventCh, err := client.WatchAll(t.Context(), nil, t.Context().Done())
	require.NoError(t, err)
	<-eventCh

	parent := inferencev1.ParentStatus{
		ParentRef:      inferencev1.ParentReference{Kind: kindGateway, Name: "my-gateway", Namespace: "default"},
		ControllerName: controllerName,
	}

	report := newStatusReport()
	report.gatewayListeners = []gatewayWithListeners{{gateway: &gatev1.Gateway{Name: "my-gateway", Namespace: "default"}}}
	report.RecordInferencePoolStatus(ktypes.NamespacedName{Namespace: "default", Name: "vllm-pool"}, parent)
	report.Flush(t.Context(), client)

	pool, err := inferenceClient.InferenceV1().InferencePools("default").Get(t.Context(), "vllm-pool", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, []inferencev1.ParentStatus{parent}, pool.Status.Parents)
}

func TestLoadHTTPRoutes_InferencePool_backendFilter(t *testing.T) {
	k8sObjects, gwObjects := readResources(t, []string{"httproute/inferencepool.yml"})
	for _, object := range gwObjects {
		if route, ok := object.(*gatev1.HTTPRoute); ok {
			route.Spec.Rules[0].BackendRefs[0].Filters = []gatev1.HTTPRouteFilter{{
				Type:                  gatev1.HTTPRouteFilterRequestHeaderModifier,
				RequestHeaderModifier: &gatev1.HTTPHeaderFilter{Set: []gatev1.HTTPHeader{{Name: "X-Foo", Value: "bar"}}},
			}}
		}
	}

	pool := &inferencev1.InferencePool{
		Name:      "vllm-pool",
		Namespace: "default",
		Spec: inferencev1.InferencePoolSpec{
			TargetPorts:       []inferencev1.Port{{Number: 8000}},
			EndpointPickerRef: &inferencev1.EndpointPickerRef{Name: "vllm-epp", Port: &inferencev1.Port{Number: 9002}},
		},
	}
	client := NewClient(&Provider{}, kubefake.NewClientset(k8sObjects...), newGatewaySimpleClientSet(t, gwObjects...)).
		WithInference(inferencefake.NewClientset(pool))

	eventCh, err := client.WatchAll(t.Context(), nil, t.Context().Done())
	require.NoError(t, err)
	<-eventCh

	p := Provider{
		EntryPoints:        map[string]Entrypoint{"web": {Address: ":80"}},
		InferenceExtension: true,
		k8sClient:          client,
	}

	conf, _, err := p.BuildConfiguration(t.Context())
	require.NoError(t, err)

	var pools int
	for _, service := range conf.HTTP.Services {
		if service.InferencePool == nil {
			continue
		}
		pools++

		require.Len(t, service.Middlewares, 1)
		require.Contains(t, conf.HTTP.Middlewares, service.Middlewares[0])
		assert.Equal(t, map[string]string{"X-Foo": "bar"}, conf.HTTP.Middlewares[service.Middlewares[0]].RequestHeaderModifier.Set)
	}
	assert.Equal(t, 1, pools)
}
