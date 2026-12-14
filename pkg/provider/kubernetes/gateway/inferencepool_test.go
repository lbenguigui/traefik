package gateway

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	inferencev1 "sigs.k8s.io/gateway-api-inference-extension/api/v1"
	inferencefake "sigs.k8s.io/gateway-api-inference-extension/client-go/clientset/versioned/fake"
)

func TestLoadHTTPRoutes_InferencePool(t *testing.T) {
	newPool := func(mutate func(spec *inferencev1.InferencePoolSpec)) *inferencev1.InferencePool {
		pool := &inferencev1.InferencePool{
			ObjectMeta: metav1.ObjectMeta{Name: "vllm-pool", Namespace: "default"},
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
		// expectedConditions are the conditions of the InferencePool for my-gateway, as "Type/Status/Reason".
		expectedConditions []string
	}{
		{
			desc:  "pods of the pool selector with an IP, ready or not, picker resolved to its cluster IP",
			pools: []runtime.Object{newPool(nil)},
			expected: &dynamic.InferencePool{
				EndpointPicker: dynamic.EndpointPicker{Address: "10.96.0.42:9002", FailureMode: dynamic.EndpointPickerFailOpen},
				Servers: []dynamic.Server{
					{URL: "http://10.10.0.1:8000"},
					{URL: "http://10.10.0.2:8000"},
					{URL: "http://10.10.0.3:8000"},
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
				EndpointPicker: dynamic.EndpointPicker{Address: "10.96.0.42:9002"},
				Servers: []dynamic.Server{
					{URL: "h2c://10.10.0.1:8000"},
					{URL: "h2c://10.10.0.1:8001"},
					{URL: "h2c://10.10.0.2:8000"},
					{URL: "h2c://10.10.0.2:8001"},
					{URL: "h2c://10.10.0.3:8000"},
					{URL: "h2c://10.10.0.3:8001"},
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

			client := NewClient(&Provider{}, kubefake.NewClientset(k8sObjects...), newGatewaySimpleClientSet(t, gwObjects...)).
				WithInference(inferencefake.NewClientset(test.pools...))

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
			for _, service := range conf.HTTP.Services {
				if service.InferencePool != nil {
					pools = append(pools, service.InferencePool)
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

func newPod(name, app, ip string, ready bool) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Labels: map[string]string{"app": app}},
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
		ObjectMeta: metav1.ObjectMeta{Name: "vllm-pool", Namespace: "default"},
		Status: inferencev1.InferencePoolStatus{Parents: []inferencev1.ParentStatus{
			parent("other", "example.com/other-controller"),
			parent("stale", controllerName),
		}},
	}
	poolName := ktypes.NamespacedName{Namespace: "default", Name: "vllm-pool"}

	// The status updates of NewClientset are not applied.
	inferenceClient := inferencefake.NewSimpleClientset(pool) //nolint:staticcheck // See above.
	client := NewClient(&Provider{}, kubefake.NewClientset(), newGatewaySimpleClientSet(t)).WithInference(inferenceClient)

	eventCh, err := client.WatchAll(t.Context(), nil, make(chan struct{}))
	require.NoError(t, err)
	<-eventCh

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
	})
	assert.Equal(t, []string{"other", "my-gateway"}, parentNames())

	// Once the informer has seen the update, the same statuses must not be written again.
	require.Eventually(t, func() bool {
		current, err := client.GetInferencePool("default", "vllm-pool")
		return err == nil && len(current.Status.Parents) == 2 && current.Status.Parents[1].ParentRef.Name == "my-gateway"
	}, 5*time.Second, 10*time.Millisecond)

	updates := len(inferenceClient.Actions())
	client.UpdateInferencePoolStatuses(t.Context(), map[ktypes.NamespacedName][]inferencev1.ParentStatus{
		poolName: {parent("my-gateway", controllerName)},
	})
	assert.Len(t, inferenceClient.Actions(), updates)

	// An InferencePool no longer referenced loses the parents managed by Traefik.
	client.UpdateInferencePoolStatuses(t.Context(), nil)
	assert.Equal(t, []string{"other"}, parentNames())
}
