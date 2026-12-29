package k8s

import (
	"testing"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	netv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func Test_detectChanges(t *testing.T) {
	tests := []struct {
		name   string
		oldObj any
		newObj any
		want   bool
	}{
		{
			name: "With nil values",
			want: true,
		},
		{
			name:   "With empty endpointslice",
			oldObj: &discoveryv1.EndpointSlice{},
			newObj: &discoveryv1.EndpointSlice{},
		},
		{
			name:   "With old nil",
			newObj: &discoveryv1.EndpointSlice{},
			want:   true,
		},
		{
			name:   "With new nil",
			oldObj: &discoveryv1.EndpointSlice{},
			want:   true,
		},
		{
			name: "With same version",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
			},
		},
		{
			name: "With different version",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
			},
		},
		{
			name: "Ingress With same version",
			oldObj: &netv1.Ingress{
				ResourceVersion: "1",
			},
			newObj: &netv1.Ingress{
				ResourceVersion: "1",
			},
		},
		{
			name: "Ingress With different version",
			oldObj: &netv1.Ingress{
				ResourceVersion: "1",
			},
			newObj: &netv1.Ingress{
				ResourceVersion: "2",
			},
			want: true,
		},
		{
			name: "With same annotations",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Annotations: map[string]string{
					"test-annotation": "_",
				},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Annotations: map[string]string{
					"test-annotation": "_",
				},
			},
		},
		{
			name: "With different annotations",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Annotations: map[string]string{
					"test-annotation": "V",
				},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Annotations: map[string]string{
					"test-annotation": "X",
				},
			},
		},
		{
			name: "With same endpoints and ports",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints:       []discoveryv1.Endpoint{},
				Ports:           []discoveryv1.EndpointPort{},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints:       []discoveryv1.Endpoint{},
				Ports:           []discoveryv1.EndpointPort{},
			},
		},
		{
			name: "With different len of endpoints",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints:       []discoveryv1.Endpoint{},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Endpoints:       []discoveryv1.Endpoint{{}},
			},
			want: true,
		},
		{
			name: "With different endpoints",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses: []string{"10.10.10.10"},
				}},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses: []string{"10.10.10.11"},
				}},
			},
			want: true,
		},
		{
			name: "With different endpoint ready condition",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Ready: new(true)},
				}},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Ready: new(false)},
				}},
			},
			want: true,
		},
		{
			name: "With different endpoint serving condition",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Serving: new(true)},
				}},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Serving: new(false)},
				}},
			},
			want: true,
		},
		{
			name: "With different endpoint terminating condition",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Terminating: new(false)},
				}},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Terminating: new(true)},
				}},
			},
			want: true,
		},
		{
			name: "With endpoint serving condition nil then explicitly true",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses: []string{"10.10.10.10"},
				}},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Serving: new(true)},
				}},
			},
		},
		{
			name: "With endpoint serving condition nil then explicitly false",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses: []string{"10.10.10.10"},
				}},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Serving: new(false)},
				}},
			},
			want: true,
		},
		{
			name: "With endpoint terminating condition nil then explicitly false",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses: []string{"10.10.10.10"},
				}},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Terminating: new(false)},
				}},
			},
		},
		{
			name: "With endpoint terminating condition nil then explicitly true",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses: []string{"10.10.10.10"},
				}},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Endpoints: []discoveryv1.Endpoint{{
					Addresses:  []string{"10.10.10.10"},
					Conditions: discoveryv1.EndpointConditions{Terminating: new(true)},
				}},
			},
			want: true,
		},
		{
			name: "With different len of ports",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Ports:           []discoveryv1.EndpointPort{},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Ports:           []discoveryv1.EndpointPort{{}},
			},
			want: true,
		},
		{
			name: "With different ports",
			oldObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "1",
				Ports: []discoveryv1.EndpointPort{{
					Port: new(int32(80)),
				}},
			},
			newObj: &discoveryv1.EndpointSlice{
				ResourceVersion: "2",
				Ports: []discoveryv1.EndpointPort{{
					Port: new(int32(8080)),
				}},
			},
			want: true,
		},
		{
			name: "With pod annotation and probe time changes",
			oldObj: &corev1.Pod{
				ResourceVersion: "1",
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			newObj: &corev1.Pod{
				ResourceVersion: "2",
				Annotations:     map[string]string{"foo": "bar"},
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastProbeTime: metav1.Now()}},
				},
			},
		},
		{
			name: "With different pod labels",
			oldObj: &corev1.Pod{
				ResourceVersion: "1",
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			newObj: &corev1.Pod{
				ResourceVersion: "2",
				Labels:          map[string]string{"app": "other"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			want: true,
		},
		{
			name: "With different pod IPs",
			oldObj: &corev1.Pod{
				ResourceVersion: "1",
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			newObj: &corev1.Pod{
				ResourceVersion: "2",
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.2",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			want: true,
		},
		{
			name: "With different pod phases",
			oldObj: &corev1.Pod{
				ResourceVersion: "1",
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			newObj: &corev1.Pod{
				ResourceVersion: "2",
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodFailed,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			want: true,
		},
		{
			name: "With different pod readiness",
			oldObj: &corev1.Pod{
				ResourceVersion: "1",
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			newObj: &corev1.Pod{
				ResourceVersion: "2",
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}},
				},
			},
			want: true,
		},
		{
			name: "With terminating pod",
			oldObj: &corev1.Pod{
				ResourceVersion: "1",
				Labels:          map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			newObj: &corev1.Pod{
				ResourceVersion:   "2",
				DeletionTimestamp: new(metav1.Now()),
				Labels:            map[string]string{"app": "vllm"},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.10.0.1",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			},
			want: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, test.want, objChanged(test.oldObj, test.newObj))
		})
	}
}
