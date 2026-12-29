package k8s

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	inferencev1 "sigs.k8s.io/gateway-api-inference-extension/api/v1"
)

type fakeInferencePoolClient struct {
	clusterIP string
	ports     []corev1.ServicePort
	pods      []*corev1.Pod
}

func (f fakeInferencePoolClient) GetService(namespace, name string) (*corev1.Service, error) {
	return &corev1.Service{Name: name, Namespace: namespace, Spec: corev1.ServiceSpec{ClusterIP: f.clusterIP, Ports: f.ports}}, nil
}

func (f fakeInferencePoolClient) ListPods(string, labels.Selector) ([]*corev1.Pod, error) {
	return f.pods, nil
}

func TestBuildInferencePoolService_servers(t *testing.T) {
	pod := func(phase corev1.PodPhase, ip string, ready corev1.ConditionStatus) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{
			Phase:      phase,
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}},
		}}
	}

	terminatingPod := pod(corev1.PodRunning, "10.10.0.1", corev1.ConditionTrue)
	terminatingPod.DeletionTimestamp = new(metav1.Now())

	testCases := []struct {
		desc     string
		pods     []*corev1.Pod
		expected []dynamic.Server
	}{
		{
			desc: "terminated pods are not servers",
			pods: []*corev1.Pod{
				pod(corev1.PodFailed, "10.10.0.1", corev1.ConditionFalse),
				pod(corev1.PodSucceeded, "10.10.0.2", corev1.ConditionFalse),
				pod(corev1.PodRunning, "10.10.0.3", corev1.ConditionTrue),
			},
			expected: []dynamic.Server{{URL: "http://10.10.0.3:8000"}},
		},
		{
			desc:     "ready pod that is terminating",
			pods:     []*corev1.Pod{terminatingPod},
			expected: []dynamic.Server{{URL: "http://10.10.0.1:8000", Fenced: true}},
		},
		{
			desc: "not ready pod before a ready one",
			pods: []*corev1.Pod{
				pod(corev1.PodRunning, "10.10.0.1", corev1.ConditionFalse),
				pod(corev1.PodRunning, "10.10.0.1", corev1.ConditionTrue),
			},
			expected: []dynamic.Server{{URL: "http://10.10.0.1:8000"}},
		},
		{
			desc: "not ready pod after a ready one",
			pods: []*corev1.Pod{
				pod(corev1.PodRunning, "10.10.0.1", corev1.ConditionTrue),
				pod(corev1.PodRunning, "10.10.0.1", corev1.ConditionFalse),
			},
			expected: []dynamic.Server{{URL: "http://10.10.0.1:8000"}},
		},
		{
			desc: "no ready pod",
			pods: []*corev1.Pod{
				pod(corev1.PodRunning, "10.10.0.1", corev1.ConditionFalse),
				pod(corev1.PodRunning, "10.10.0.1", corev1.ConditionFalse),
			},
			expected: []dynamic.Server{{URL: "http://10.10.0.1:8000", Fenced: true}},
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			pool := &inferencev1.InferencePool{Spec: inferencev1.InferencePoolSpec{
				TargetPorts:       []inferencev1.Port{{Number: 8000}},
				EndpointPickerRef: &inferencev1.EndpointPickerRef{Name: "epp", Port: &inferencev1.Port{Number: 9002}},
			}}

			service, err := BuildInferencePoolService(fakeInferencePoolClient{clusterIP: "10.96.0.42", ports: []corev1.ServicePort{{Port: 9002}}, pods: test.pods}, pool, 0)
			require.NoError(t, err)
			assert.Equal(t, test.expected, service.InferencePool.Servers)
		})
	}
}

func TestBuildInferencePoolService_pickerWithoutClusterIP(t *testing.T) {
	testCases := []struct {
		desc      string
		clusterIP string
	}{
		{desc: "no cluster IP"},
		{desc: "headless service", clusterIP: corev1.ClusterIPNone},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			pool := &inferencev1.InferencePool{Spec: inferencev1.InferencePoolSpec{
				TargetPorts:       []inferencev1.Port{{Number: 8000}},
				EndpointPickerRef: &inferencev1.EndpointPickerRef{Name: "epp", Port: &inferencev1.Port{Number: 9002}},
			}}

			_, err := BuildInferencePoolService(fakeInferencePoolClient{clusterIP: test.clusterIP}, pool, 0)
			require.ErrorContains(t, err, "has no cluster IP")
		})
	}
}

func TestBuildInferencePoolService_pickerPort(t *testing.T) {
	testCases := []struct {
		desc          string
		ports         []corev1.ServicePort
		expectedError string
	}{
		{desc: "TCP port", ports: []corev1.ServicePort{{Port: 9002, Protocol: corev1.ProtocolTCP}}},
		{desc: "port without protocol", ports: []corev1.ServicePort{{Port: 9002}}},
		{desc: "UDP and TCP ports", ports: []corev1.ServicePort{{Port: 9002, Protocol: corev1.ProtocolUDP}, {Port: 9002, Protocol: corev1.ProtocolTCP}}},
		{desc: "no port", expectedError: "has no TCP port 9002"},
		{desc: "other port", ports: []corev1.ServicePort{{Port: 9003}}, expectedError: "has no TCP port 9002"},
		{desc: "UDP port only", ports: []corev1.ServicePort{{Port: 9002, Protocol: corev1.ProtocolUDP}}, expectedError: "has no TCP port 9002"},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			pool := &inferencev1.InferencePool{Spec: inferencev1.InferencePoolSpec{
				TargetPorts:       []inferencev1.Port{{Number: 8000}},
				EndpointPickerRef: &inferencev1.EndpointPickerRef{Name: "epp", Port: &inferencev1.Port{Number: 9002}},
			}}

			service, err := BuildInferencePoolService(fakeInferencePoolClient{clusterIP: "10.96.0.42", ports: test.ports}, pool, 0)
			if test.expectedError != "" {
				require.ErrorContains(t, err, test.expectedError)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, "10.96.0.42:9002", service.InferencePool.EndpointPicker.Address)
		})
	}
}
