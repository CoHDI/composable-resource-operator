/**
 * (C) Copyright IBM Corp. 2024.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package controller

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	gpuv1 "github.com/NVIDIA/gpu-operator/api/v1"
	metal3v1alpha1 "github.com/metal3-io/baremetal-operator/apis/metal3.io/v1alpha1"
	machinev1beta1 "github.com/metal3-io/cluster-api-provider-metal3/api/v1beta1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/format"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsclientset "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	crov1alpha1 "github.com/CoHDI/composable-resource-operator/api/v1alpha1"
	"github.com/CoHDI/composable-resource-operator/internal/utils/devicetaintrule"
	// +kubebuilder:scaffold:imports
)

// These tests use Ginkgo (BDD-style Go testing framework). Refer to
// http://onsi.github.io/ginkgo/ to learn more about Ginkgo.

var (
	worker0Name = "worker-0"
	worker1Name = "worker-1"
	worker2Name = "worker-2"
	worker3Name = "worker-3"
	worker4Name = "worker-4"
	worker5Name = "worker-5"
	worker6Name = "worker-6"
	worker7Name = "worker-7"
)

var openShiftMachineGVK = schema.GroupVersionKind{
	Group:   "machine.openshift.io",
	Version: "v1beta1",
	Kind:    "Machine",
}

func newOpenShiftMachine(name, namespace string, annotations map[string]string) *unstructured.Unstructured {
	machine := &unstructured.Unstructured{}
	machine.SetGroupVersionKind(openShiftMachineGVK)
	machine.SetName(name)
	machine.SetNamespace(namespace)
	machine.SetAnnotations(annotations)
	return machine
}

func deleteAllOpenShiftMachines(namespace string) {
	machine := &unstructured.Unstructured{}
	machine.SetGroupVersionKind(openShiftMachineGVK)
	Expect(k8sClient.DeleteAllOf(ctx, machine, client.InNamespace(namespace))).NotTo(HaveOccurred())
}

func newMetal3Machine(name, namespace string, annotations map[string]string) *machinev1beta1.Metal3Machine {
	return &machinev1beta1.Metal3Machine{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Annotations: annotations,
		},
	}
}

func deleteAllMetal3Machines(namespace string) {
	Expect(k8sClient.DeleteAllOf(ctx, &machinev1beta1.Metal3Machine{}, client.InNamespace(namespace))).NotTo(HaveOccurred())
}

func installOpenShiftMachineCRD(ctx context.Context, cfg *rest.Config) {
	apiExtensionsClient, err := apiextensionsclientset.NewForConfig(cfg)
	Expect(err).NotTo(HaveOccurred())

	crd, err := apiExtensionsClient.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{
			Name: "machines.machine.openshift.io",
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "machine.openshift.io",
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Kind:     "Machine",
				ListKind: "MachineList",
				Plural:   "machines",
				Singular: "machine",
			},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    "v1beta1",
					Served:  true,
					Storage: true,
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type:                   "object",
							XPreserveUnknownFields: ptr.To(true),
						},
					},
				},
			},
		},
	}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	err = wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
		current, err := apiExtensionsClient.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, crd.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		for _, condition := range current.Status.Conditions {
			if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
				return true, nil
			}
		}
		return false, nil
	})
	Expect(err).NotTo(HaveOccurred())
}

var (
	composableResource0Name = "gpu-00000000-temp-uuid-0000-000000000000"
	composableResource1Name = "gpu-00000000-temp-uuid-0000-000000000001"
	composableResource2Name = "gpu-00000000-temp-uuid-0000-000000000002"
	composableResource3Name = "gpu-00000000-temp-uuid-0000-000000000003"
	composableResource4Name = "gpu-00000000-temp-uuid-0000-000000000004"
	composableResource5Name = "gpu-00000000-temp-uuid-0000-000000000005"
	composableResource6Name = "gpu-00000000-temp-uuid-0000-000000000006"
)

func installNvidiaClusterPolicyCRD(ctx context.Context, cfg *rest.Config) {
	apiExtensionsClient, err := apiextensionsclientset.NewForConfig(cfg)
	Expect(err).NotTo(HaveOccurred())

	crd, err := apiExtensionsClient.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{
			Name: "clusterpolicies.nvidia.com",
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "nvidia.com",
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Kind:     "ClusterPolicy",
				ListKind: "ClusterPolicyList",
				Plural:   "clusterpolicies",
				Singular: "clusterpolicy",
			},
			Scope: apiextensionsv1.ClusterScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    "v1",
					Served:  true,
					Storage: true,
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type:                   "object",
							XPreserveUnknownFields: ptr.To(true),
						},
					},
				},
			},
		},
	}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	err = wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
		current, err := apiExtensionsClient.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, crd.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		for _, condition := range current.Status.Conditions {
			if condition.Type == apiextensionsv1.Established && condition.Status == apiextensionsv1.ConditionTrue {
				return true, nil
			}
		}
		return false, nil
	})
	Expect(err).NotTo(HaveOccurred())
}

func createNvidiaClusterPolicy() {
	clusterPolicy := &gpuv1.ClusterPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-cluster-policy"},
	}
	err := k8sClient.Create(ctx, clusterPolicy)
	if err != nil && !k8serrors.IsAlreadyExists(err) {
		Expect(err).To(Succeed())
	}
}

func deleteAllNvidiaClusterPolicies() {
	Expect(k8sClient.DeleteAllOf(ctx, &gpuv1.ClusterPolicy{})).NotTo(HaveOccurred())
}

type myStatusWriter struct {
	client.StatusWriter
	mockStatusUpdate func(originalUpdate func(client.Object, ...client.SubResourceUpdateOption) error, ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error
}

func (m *myStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if m.mockStatusUpdate != nil {
		original := func(o client.Object, opt ...client.SubResourceUpdateOption) error {
			return m.StatusWriter.Update(ctx, o, opt...)
		}

		return m.mockStatusUpdate(original, ctx, obj, opts...)
	}
	return m.StatusWriter.Update(ctx, obj, opts...)
}

type MyClient struct {
	client.Client
	MockGet          func(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error
	MockCreate       func(ctx context.Context, obj client.Object, opts ...client.CreateOption) error
	MockList         func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error
	MockUpdate       func(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error
	MockStatusUpdate func(originalUpdate func(client.Object, ...client.SubResourceUpdateOption) error, ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error
	MockDelete       func(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error
}

func (m *MyClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if m.MockGet != nil {
		return m.MockGet(ctx, key, obj, opts...)
	}
	return m.Client.Get(ctx, key, obj, opts...)
}

func (m *MyClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if m.MockCreate != nil {
		return m.MockCreate(ctx, obj, opts...)
	}
	return m.Client.Create(ctx, obj, opts...)
}

func (m *MyClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if m.MockList != nil {
		return m.MockList(ctx, list, opts...)
	}
	return m.Client.List(ctx, list, opts...)
}

func (m *MyClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if m.MockUpdate != nil {
		return m.MockUpdate(ctx, obj, opts...)
	}
	return m.Client.Update(ctx, obj, opts...)
}

func (m *MyClient) Status() client.StatusWriter {
	return &myStatusWriter{
		StatusWriter:     m.Client.Status(),
		mockStatusUpdate: m.MockStatusUpdate,
	}
}

func (m *MyClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if m.MockDelete != nil {
		return m.MockDelete(ctx, obj, opts...)
	}
	return m.Client.Delete(ctx, obj, opts...)
}

type MockExecutor struct {
	StreamWithContextFunc func(context.Context, remotecommand.StreamOptions) error
	StreamFunc            func(remotecommand.StreamOptions) error
}

func (m *MockExecutor) StreamWithContext(ctx context.Context, opts remotecommand.StreamOptions) error {
	return m.StreamWithContextFunc(ctx, opts)
}

func (m *MockExecutor) Stream(opts remotecommand.StreamOptions) error {
	return m.StreamFunc(opts)
}

func callFunction(fn interface{}, args ...interface{}) error {
	v := reflect.ValueOf(fn)

	if v.IsNil() {
		return nil
	}

	if v.Kind() != reflect.Func {
		return fmt.Errorf("non-function passed, got %T", fn)
	}

	in := make([]reflect.Value, len(args))
	for i, arg := range args {
		in[i] = reflect.ValueOf(arg)
	}
	v.Call(in)

	return nil
}

var (
	ctx       context.Context
	cancel    context.CancelFunc
	testEnv   *envtest.Environment
	cfg       *rest.Config
	k8sClient *MyClient
)

func TestControllers(t *testing.T) {
	RegisterFailHandler(Fail)

	RunSpecs(t, "Controller Suite")
}

var _ = BeforeSuite(func() {
	format.MaxLength = 1000
	format.TruncatedDiff = false

	os.Setenv("NVIDIA_GPU_OPERATOR_NAMESPACE", "nvidia-gpu-operator")

	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))

	ctx, cancel = context.WithCancel(context.TODO())

	// Resolve the module cache the same way the go command does, so that the CRDs downloaded by
	// "make download-test-crds" are found even when GOPATH or GOMODCACHE is not the default.
	goModCacheOutput, err := exec.Command("go", "env", "GOMODCACHE").Output()
	Expect(err).NotTo(HaveOccurred(), "failed to run 'go env GOMODCACHE'")
	goModCache := strings.TrimSpace(string(goModCacheOutput))
	Expect(goModCache).NotTo(BeEmpty())
	machineCRDPath := filepath.Join(goModCache, "github.com", "metal3-io", "cluster-api-provider-metal3@v1.9.3", "config", "crd", "bases")
	bmhCRDPath := filepath.Join(goModCache, "github.com", "metal3-io", "baremetal-operator@v0.9.1", "config", "base", "crds", "bases")
	By("bootstrapping test environment")
	testEnv = &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "config", "crd", "bases"),
			machineCRDPath,
			bmhCRDPath,
		},
		ErrorIfCRDPathMissing: true,

		// Leave BinaryAssetsDirectory unset so envtest honors KUBEBUILDER_ASSETS
		// from `make test`. That path is prepared for ENVTEST_K8S_VERSION (1.37+).
	}

	// cfg is defined in this file globally.
	cfg, err = testEnv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(cfg).NotTo(BeNil())
	installOpenShiftMachineCRD(ctx, cfg)
	installNvidiaClusterPolicyCRD(ctx, cfg)

	s := scheme.Scheme
	Expect(crov1alpha1.AddToScheme(s)).NotTo(HaveOccurred())
	Expect(machinev1beta1.AddToScheme(s)).NotTo(HaveOccurred())
	Expect(metal3v1alpha1.AddToScheme(s)).NotTo(HaveOccurred())
	Expect(gpuv1.AddToScheme(s)).NotTo(HaveOccurred())
	// +kubebuilder:scaffold:scheme

	tempClient, err := client.New(cfg, client.Options{Scheme: s})
	Expect(err).NotTo(HaveOccurred())
	Expect(tempClient).NotTo(BeNil())
	k8sClient = &MyClient{
		Client: tempClient,
	}
})

var _ = AfterSuite(func() {
	By("tearing down the test environment")
	cancel()
	err := testEnv.Stop()
	Expect(err).NotTo(HaveOccurred())
})

func envtestAssetsDir(envVar string) string {
	dir := os.Getenv(envVar)
	if dir == "" {
		Skip(fmt.Sprintf("%s is not set; run 'make envtest-assets' or 'make test' to download Kubernetes envtest binaries", envVar))
	}
	return dir
}

func startVersionedEnvtest(assetsEnv string, apiServerArgs []string) (*envtest.Environment, *rest.Config) {
	assetsDir := envtestAssetsDir(assetsEnv)
	// Pin binary paths. envtest prefers KUBEBUILDER_ASSETS over BinaryAssetsDirectory,
	// and `make test` sets that to the 1.37+ assets used by BeforeSuite.
	localEnv := &envtest.Environment{
		BinaryAssetsDirectory: assetsDir,
		ControlPlane: envtest.ControlPlane{
			APIServer: &envtest.APIServer{
				Path: filepath.Join(assetsDir, "kube-apiserver"),
				Args: apiServerArgs,
			},
			Etcd: &envtest.Etcd{
				Path: filepath.Join(assetsDir, "etcd"),
			},
			KubectlPath: filepath.Join(assetsDir, "kubectl"),
		},
	}
	localCfg, err := localEnv.Start()
	Expect(err).NotTo(HaveOccurred())
	return localEnv, localCfg
}

func expectDeviceTaintRuleVersion(restCfg *rest.Config, version string) {
	dynamicClient, err := dynamic.NewForConfig(restCfg)
	Expect(err).NotTo(HaveOccurred())
	clientset, err := kubernetes.NewForConfig(restCfg)
	Expect(err).NotTo(HaveOccurred())
	dtrClient, err := devicetaintrule.New(dynamicClient, clientset.Discovery())
	Expect(err).NotTo(HaveOccurred())
	Expect(dtrClient.Version()).To(Equal(version))
}

// DeviceTaintRule version selection tests cover:
//   - v1.37+ control plane (existing cfg from BeforeSuite / KUBEBUILDER_ASSETS) → v1
//   - v1.36 with v1beta2 registered and DRADeviceTaintRules on → v1beta2
//   - v1.36 with DRADeviceTaintRules off, both v1beta2 and v1alpha3 registered → v1beta2
//   - v1.36 with DRADeviceTaintRules off, only v1alpha3 registered → v1alpha3
//   - v1.35 (v1alpha3 only) → v1alpha3
//
// Extra control planes use ENVTEST_ASSETS_1_35 / ENVTEST_ASSETS_1_36 from `make test`.
var _ = Describe("DeviceTaintRule version selection", func() {
	Describe("against a v1.37+", func() {
		It("should select v1 as the preferred API version", func() {
			expectDeviceTaintRuleVersion(cfg, "v1")
		})
	})

	Describe("against a v1.36 when DRADeviceTaintRules feature gate is enabled", Ordered, func() {
		var (
			localEnv *envtest.Environment
			localCfg *rest.Config
		)

		BeforeAll(func() {
			localEnv, localCfg = startVersionedEnvtest("ENVTEST_ASSETS_1_36", []string{
				"--feature-gates=DRADeviceTaintRules=true",
				"--runtime-config=resource.k8s.io/v1beta2=true",
			})
		})

		AfterAll(func() {
			if localEnv != nil {
				Expect(localEnv.Stop()).To(Succeed())
			}
		})

		It("should select v1beta2 as the API version", func() {
			expectDeviceTaintRuleVersion(localCfg, "v1beta2")
		})
	})

	Describe("against a v1.36 when DRADeviceTaintRules disabled and v1beta2/v1alpha3 registered", Ordered, func() {
		var (
			localEnv *envtest.Environment
			localCfg *rest.Config
		)

		BeforeAll(func() {
			localEnv, localCfg = startVersionedEnvtest("ENVTEST_ASSETS_1_36", []string{
				"--runtime-config=resource.k8s.io/v1beta2=true,resource.k8s.io/v1alpha3=true",
			})
		})

		AfterAll(func() {
			if localEnv != nil {
				Expect(localEnv.Stop()).To(Succeed())
			}
		})

		It("should select v1beta2 as the API version", func() {
			expectDeviceTaintRuleVersion(localCfg, "v1beta2")
		})
	})

	Describe("against a v1.36 when DRADeviceTaintRules disabled and only v1alpha3 registered", Ordered, func() {
		var (
			localEnv *envtest.Environment
			localCfg *rest.Config
		)

		BeforeAll(func() {
			localEnv, localCfg = startVersionedEnvtest("ENVTEST_ASSETS_1_36", []string{
				"--runtime-config=resource.k8s.io/v1alpha3=true",
			})
		})

		AfterAll(func() {
			if localEnv != nil {
				Expect(localEnv.Stop()).To(Succeed())
			}
		})

		It("should fall back to v1alpha3 as the API version", func() {
			expectDeviceTaintRuleVersion(localCfg, "v1alpha3")
		})
	})

	Describe("against a v1.35", Ordered, func() {
		var (
			localEnv *envtest.Environment
			localCfg *rest.Config
		)

		BeforeAll(func() {
			localEnv, localCfg = startVersionedEnvtest("ENVTEST_ASSETS_1_35", []string{
				"--runtime-config=resource.k8s.io/v1alpha3=true",
			})
		})

		AfterAll(func() {
			if localEnv != nil {
				Expect(localEnv.Stop()).To(Succeed())
			}
		})

		It("should select v1alpha3 as the API version", func() {
			expectDeviceTaintRuleVersion(localCfg, "v1alpha3")
		})
	})
})
