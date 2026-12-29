package crd

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	ptypes "github.com/traefik/paerser/types"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	traefikcrdfake "github.com/traefik/traefik/v3/pkg/provider/kubernetes/crd/generated/clientset/versioned/fake"
	traefikv1alpha1 "github.com/traefik/traefik/v3/pkg/provider/kubernetes/crd/traefikio/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	kerror "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	inferencev1 "sigs.k8s.io/gateway-api-inference-extension/api/v1"
	inferencefake "sigs.k8s.io/gateway-api-inference-extension/client-go/clientset/versioned/fake"
)

func TestLoadIngressRoutes_InferencePool(t *testing.T) {
	newPool := func(name string) *inferencev1.InferencePool {
		return &inferencev1.InferencePool{
			Name:      name,
			Namespace: "default",
			Spec: inferencev1.InferencePoolSpec{
				Selector:    inferencev1.LabelSelector{MatchLabels: map[inferencev1.LabelKey]inferencev1.LabelValue{"app": inferencev1.LabelValue(name)}},
				TargetPorts: []inferencev1.Port{{Number: 8000}},
				EndpointPickerRef: &inferencev1.EndpointPickerRef{
					Name:        "vllm-epp",
					Port:        &inferencev1.Port{Number: 9002},
					FailureMode: inferencev1.EndpointPickerFailOpen,
				},
			},
		}
	}

	testCases := []struct {
		desc             string
		safeNaming       bool
		inference        bool
		pools            []runtime.Object
		expectedRouters  int
		expectedPrimary  string
		expectedFallback string
	}{
		{
			desc:             "legacy naming",
			inference:        true,
			pools:            []runtime.Object{newPool("vllm-pool"), newPool("vllm-pool-b")},
			expectedRouters:  2,
			expectedPrimary:  "vllm-pool",
			expectedFallback: "vllm-pool-b",
		},
		{
			desc:             "safe naming",
			safeNaming:       true,
			inference:        true,
			pools:            []runtime.Object{newPool("vllm-pool"), newPool("vllm-pool-b")},
			expectedRouters:  2,
			expectedPrimary:  "vllm-pool",
			expectedFallback: "vllm-pool-b",
		},
		{
			desc:      "missing InferencePool",
			inference: true,
			// The route to the TraefikService stays, as with any TraefikService that cannot be built.
			expectedRouters: 1,
		},
		{
			desc:            "inference extension disabled",
			expectedRouters: 1,
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			k8sObjects, crdObjects := readResources(t, []string{"with_inference_pool.yml"})
			// The fixture parser does not support Pods.
			k8sObjects = append(k8sObjects,
				newPoolPod("vllm-1", "vllm-pool", "10.10.0.1", corev1.ConditionTrue),
				newPoolPod("vllm-2", "vllm-pool", "10.10.0.2", corev1.ConditionFalse),
				newPoolPod("vllm-b-1", "vllm-pool-b", "10.10.1.1", corev1.ConditionTrue),
			)

			p := Provider{SafeNaming: &test.safeNaming, InferenceExtensionTimeout: ptypes.Duration(time.Minute)}
			client := NewClient(&p, kubefake.NewClientset(k8sObjects...), traefikcrdfake.NewClientset(crdObjects...))
			if test.inference {
				client.WithInference(inferencefake.NewClientset(test.pools...))
			}

			eventCh, err := client.WatchAll(nil, make(chan struct{}))
			require.NoError(t, err)
			<-eventCh

			conf := p.BuildConfiguration(t.Context(), client)
			require.Len(t, conf.HTTP.Routers, test.expectedRouters)

			var direct *dynamic.Service
			var failover *dynamic.Failover
			for _, router := range conf.HTTP.Routers {
				service := conf.HTTP.Services[router.Service]
				if router.Rule == "Host(`direct.localhost`)" {
					direct = service
				} else if service != nil {
					failover = service.Failover
				}
			}

			if test.expectedPrimary == "" {
				assert.Nil(t, direct)
				assert.Nil(t, failover)
				return
			}

			expectedPool := &dynamic.InferencePool{
				EndpointPicker: dynamic.EndpointPicker{Address: "10.96.0.42:9002", Timeout: ptypes.Duration(time.Minute), FailureMode: dynamic.EndpointPickerFailOpen},
				Servers: []dynamic.Server{
					{URL: "http://10.10.0.1:8000"},
					{URL: "http://10.10.0.2:8000", Fenced: true},
				},
			}

			expectedDirectPool := *expectedPool
			expectedDirectPool.ServersTransport = "default-my-transport"
			expectedDirectPool.EndpointPicker.ServersTransport = "default-epp-transport"

			require.NotNil(t, direct)
			assert.Equal(t, &expectedDirectPool, direct.InferencePool)
			assert.Equal(t, []string{"default-my-middleware"}, direct.Middlewares)
			assert.Equal(t, test.expectedPrimary, direct.Metadata.Kubernetes.Primary.Name)
			assert.Equal(t, "InferencePool", direct.Metadata.Kubernetes.Primary.Kind)

			require.NotNil(t, failover)
			if !test.safeNaming {
				// A Service port cannot have this name, so a Service named like the pool cannot replace it.
				assert.Equal(t, "default-vllm-pool-InferencePool", failover.Service)
			}
			primary, fallback := conf.HTTP.Services[failover.Service], conf.HTTP.Services[failover.Fallback]

			require.NotNil(t, primary)
			assert.Equal(t, expectedPool, primary.InferencePool)
			assert.Equal(t, test.expectedPrimary, primary.Metadata.Kubernetes.Primary.Name)

			require.NotNil(t, fallback)
			assert.Equal(t, []dynamic.Server{{URL: "http://10.10.1.1:8000"}}, fallback.InferencePool.Servers)
			assert.Equal(t, test.expectedFallback, fallback.Metadata.Kubernetes.Primary.Name)
		})
	}
}

func TestNameAndService_endpointPickerServersTransport(t *testing.T) {
	for _, kind := range []string{"", "Service", "TraefikService"} {
		t.Run("kind "+kind, func(t *testing.T) {
			t.Parallel()

			_, _, err := configBuilder{}.nameAndService(t.Context(), "default", traefikv1alpha1.LoadBalancerSpec{
				Name:                           "whoami",
				Kind:                           kind,
				EndpointPickerServersTransport: "epp-transport",
			}, "")
			require.ErrorContains(t, err, "endpointPickerServersTransport can only be used with an InferencePool")
		})
	}
}

func newPoolPod(name, app, ip string, ready corev1.ConditionStatus) *corev1.Pod {
	return &corev1.Pod{
		Name:      name,
		Namespace: "default",
		Labels:    map[string]string{"app": app},
		Status: corev1.PodStatus{
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}},
		},
	}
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

			client := NewClient(&Provider{}, csKube, traefikcrdfake.NewClientset()).WithInference(csInference)

			_, err := client.WatchAll(nil, t.Context().Done())
			require.ErrorIs(t, err, test.err)
			require.ErrorContains(t, err, test.expectedErr)

			// The provider retries with the same client, which must recover once the CRD or the RBAC is there.
			listErr = nil

			eventCh, err := client.WatchAll(nil, t.Context().Done())
			require.NoError(t, err)
			<-eventCh

			_, err = client.GetInferencePool("default", "vllm-pool")
			require.NoError(t, err)
		})
	}
}

func TestClient_WatchAll_podEvent(t *testing.T) {
	csKube := kubefake.NewClientset()
	client := NewClient(&Provider{}, csKube, traefikcrdfake.NewClientset()).WithInference(inferencefake.NewClientset())

	eventCh, err := client.WatchAll(nil, t.Context().Done())
	require.NoError(t, err)

	// The fake clientset loses the pods created between the list and the watch of the informer, hence the several pods.
	var created int
	require.Eventually(t, func() bool {
		created++
		_, err := csKube.CoreV1().Pods("default").Create(t.Context(), newPoolPod(fmt.Sprintf("vllm-%d", created), "vllm", "10.10.0.1", corev1.ConditionTrue), metav1.CreateOptions{})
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
