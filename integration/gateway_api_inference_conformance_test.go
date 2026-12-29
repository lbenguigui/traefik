//go:build gatewayAPIInferenceConformance

package integration

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/k3s"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/traefik/traefik/v3/integration/try"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kclientset "k8s.io/client-go/kubernetes"
	kscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	klog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	inferencev1 "sigs.k8s.io/gateway-api-inference-extension/api/v1"
	gie "sigs.k8s.io/gateway-api-inference-extension/conformance"
	"sigs.k8s.io/gateway-api-inference-extension/conformance/tests"
	inferenceconfig "sigs.k8s.io/gateway-api-inference-extension/conformance/utils/config"
	gatev1 "sigs.k8s.io/gateway-api/apis/v1"
	v1 "sigs.k8s.io/gateway-api/conformance/apis/v1"
	ksuite "sigs.k8s.io/gateway-api/conformance/utils/suite"
)

// inferenceConformanceNamespace holds the Gateways of the conformance suite, which waits for their data plane there.
const inferenceConformanceNamespace = "inference-conformance-infra"

// inferenceExtensionVersion is the version of the InferencePool CRD the fixtures install.
const inferenceExtensionVersion = "v1.6.2"

// GatewayAPIInferenceConformanceSuite runs the Gateway API Inference Extension conformance suite
// against a single, statically deployed Traefik instance serving every Gateway.
type GatewayAPIInferenceConformanceSuite struct {
	BaseSuite

	k3sContainer *k3s.K3sContainer
	kubeClient   client.Client
	clientOpts   client.Options
	restConfig   *rest.Config
	clientSet    *kclientset.Clientset
}

func TestGatewayAPIInferenceConformanceSuite(t *testing.T) {
	suite.Run(t, new(GatewayAPIInferenceConformanceSuite))
}

func (s *GatewayAPIInferenceConformanceSuite) SetupSuite() {
	s.BaseSuite.SetupSuite()

	// Avoid panic.
	klog.SetLogger(zap.New())

	ctx := s.T().Context()

	provider, err := testcontainers.ProviderDocker.GetProvider()
	require.NoError(s.T(), err)

	// Ensure image is available locally.
	images, err := provider.ListImages(ctx)
	require.NoError(s.T(), err)

	if !slices.ContainsFunc(images, func(img testcontainers.ImageInfo) bool {
		return img.Name == traefikImage
	}) {
		s.T().Fatal("Traefik image is not present")
	}

	s.k3sContainer, err = k3s.Run(
		ctx,
		k3sImage,
		k3s.WithManifest("./fixtures/gateway-api-conformance/00-experimental-v1.7.0.yml"),
		k3s.WithManifest("./fixtures/gateway-api-inference-conformance/00-inferencepool-v1.6.2.yml"),
		k3s.WithManifest("./fixtures/gateway-api-inference-conformance/01-rbac.yml"),
		k3s.WithManifest("./fixtures/gateway-api-inference-conformance/02-traefik.yml"),
		network.WithNetwork(nil, s.network),
	)
	require.NoError(s.T(), err)

	require.NoError(s.T(), s.k3sContainer.LoadImages(ctx, traefikImage))

	exitCode, _, err := s.k3sContainer.Exec(ctx, []string{"kubectl", "wait", "-n", inferenceConformanceNamespace, traefikDeployment, "--for=condition=Available", "--timeout=60s"})
	if err != nil || exitCode > 0 {
		s.T().Fatalf("Traefik pod is not ready: %v", err)
	}

	kubeConfigYaml, err := s.k3sContainer.GetKubeConfig(ctx)
	require.NoError(s.T(), err)

	s.restConfig, err = clientcmd.RESTConfigFromKubeConfig(kubeConfigYaml)
	require.NoError(s.T(), err)

	scheme := runtime.NewScheme()
	require.NoError(s.T(), kscheme.AddToScheme(scheme))
	require.NoError(s.T(), gatev1.Install(scheme))
	require.NoError(s.T(), apiextensionsv1.AddToScheme(scheme))
	require.NoError(s.T(), inferencev1.Install(scheme))

	s.clientOpts = client.Options{Scheme: scheme}
	s.kubeClient, err = client.New(s.restConfig, s.clientOpts)
	require.NoError(s.T(), err)

	s.clientSet, err = kclientset.NewForConfig(s.restConfig)
	require.NoError(s.T(), err)
}

func (s *GatewayAPIInferenceConformanceSuite) TearDownSuite() {
	ctx := s.T().Context()

	if s.T().Failed() || *showLog {
		k3sLogs, err := s.k3sContainer.Logs(ctx)
		if err == nil {
			if res, err := io.ReadAll(k3sLogs); err == nil {
				s.T().Log(string(res))
			}
		}

		exitCode, result, err := s.k3sContainer.Exec(ctx, []string{"kubectl", "logs", "-n", inferenceConformanceNamespace, traefikDeployment})
		if err == nil || exitCode == 0 {
			if res, err := io.ReadAll(result); err == nil {
				s.T().Log(string(res))
			}
		}
	}

	require.NoError(s.T(), s.k3sContainer.Terminate(ctx))

	s.BaseSuite.TearDownSuite()
}

func (s *GatewayAPIInferenceConformanceSuite) TestK8sGatewayAPIInferenceConformance() {
	// Wait for traefik to start
	k3sContainerIP, err := s.k3sContainer.ContainerIP(s.T().Context())
	require.NoError(s.T(), err)

	err = try.GetRequest("http://"+k3sContainerIP+":9000/api/entrypoints", 10*time.Second, try.BodyContains(`"name":"web"`))
	require.NoError(s.T(), err)

	// Traefik balances the weighted backendRefs in a fixed order, so a request pinned to a pod of the
	// lighter of two weighted InferencePools never succeeds several times in a row, which
	// GatewayWeightedAcrossTwoInferencePools requires to warm up its pods.
	timeoutConfig := inferenceconfig.DefaultInferenceExtensionTimeoutConfig().TimeoutConfig
	timeoutConfig.RequiredConsecutiveSuccesses = 1

	options := ksuite.ConformanceOptions{
		Client:        s.kubeClient,
		ClientOptions: s.clientOpts,
		Clientset:     s.clientSet,
		RestConfig:    s.restConfig,
		BaseManifests: "resources/base.yaml",
		ManifestFS:    []fs.FS{&gie.Manifests},
		ConfigurableOptions: ksuite.ConfigurableOptions{
			GatewayClassName:     "traefik",
			Debug:                true,
			CleanupBaseResources: true,
			CleanupTestResources: true,
			TimeoutConfig:        timeoutConfig,
			RunTest:              *gatewayAPIConformanceRunTest,
			Implementation: v1.Implementation{
				Organization: "traefik",
				Project:      "traefik",
				URL:          "https://traefik.io/",
				Version:      *traefikVersion,
				Contact:      []string{"@traefik/maintainers"},
			},
			ConformanceProfiles: []ksuite.ConformanceProfileName{gie.GatewayLayerProfileName},
			SupportedFeatures:   gie.GatewayLayerProfile.CoreFeatures.UnsortedList(),
		},
	}

	// The steps of gie.RunConformanceWithOptions, except for the report: the suite only stops considering
	// itself running in a cleanup function it registers when run, so the report is generated from a
	// cleanup function registered beforehand, for it to run after.
	ksuite.RegisterConformanceProfile(gie.GatewayLayerProfile)

	cSuite, err := ksuite.NewConformanceTestSuite(options)
	require.NoError(s.T(), err)

	s.T().Cleanup(func() {
		report, err := cSuite.Report()
		require.NoError(s.T(), err, "failed generating conformance report")

		inferenceReport := gie.GatewayAPIInferenceExtensionConformanceReport{
			GatewayAPIInferenceExtensionVersion: inferenceExtensionVersion,
			ConformanceReport:                   *report,
		}

		require.NoError(s.T(), os.MkdirAll("./gateway-api-inference-conformance-reports/"+inferenceExtensionVersion, 0o755))
		outFile := filepath.Join("gateway-api-inference-conformance-reports/"+inferenceExtensionVersion, fmt.Sprintf("%s-%s-%s-report.yaml", report.GatewayAPIChannel, report.Version, report.Mode))
		require.NoError(s.T(), inferenceReport.WriteReport(s.T().Logf, outFile))
	})

	gie.SetupConformanceTestSuite(s.T().Context(), s.T(), cSuite, options, tests.ConformanceTests)

	err = cSuite.Run(s.T(), tests.ConformanceTests)
	require.NoError(s.T(), err)
}
