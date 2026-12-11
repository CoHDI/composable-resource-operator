/**
 * (C) Copyright 2025 The CoHDI Authors.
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

package utils

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"

	"testing"

	crov1alpha1 "github.com/CoHDI/composable-resource-operator/api/v1alpha1"
	"github.com/CoHDI/composable-resource-operator/internal/utils/devicetaintrule"
	gpuv1 "github.com/NVIDIA/gpu-operator/api/v1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestUtilsGPUs(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Utils GPUs Suite")
}

func testPod(nodeName string, phase corev1.PodPhase, ready corev1.ConditionStatus) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "nvidia-driver-daemonset-test",
			Namespace: "gpu-operator",
			Labels: map[string]string{
				"app.kubernetes.io/component": "nvidia-driver",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{{
				Name:  "nvidia-driver-ctr",
				Image: "nvcr.io/nvidia/driver",
			}},
		},
		Status: corev1.PodStatus{
			Phase: phase,
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodReady,
				Status: ready,
			}},
		},
	}
}

func testResourceSlice(deviceUUID *string) *resourcev1.ResourceSlice {
	return &resourcev1.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "resourceslice-test"},
		Spec: resourcev1.ResourceSliceSpec{
			Driver: "nvidia",
			Pool: resourcev1.ResourcePool{
				Name: "test1",
			},
			Devices: []resourcev1.Device{{
				Name: "gpu-0",
				Attributes: map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
					"uuid": {StringValue: deviceUUID},
				},
			}},
		},
	}
}

func testComposableResource(deviceUUID string) *crov1alpha1.ComposableResource {
	return &crov1alpha1.ComposableResource{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-0"},
		Status:     crov1alpha1.ComposableResourceStatus{DeviceID: deviceUUID},
		Spec:       crov1alpha1.ComposableResourceSpec{TargetNode: "worker-1"},
	}
}

type fakeDeviceTaintClient struct {
	created map[string]devicetaintrule.TaintSpec
	deleted map[string]bool
	exists  map[string]bool
}

func newFakeDeviceTaintClient(existing ...string) *fakeDeviceTaintClient {
	c := &fakeDeviceTaintClient{
		created: map[string]devicetaintrule.TaintSpec{},
		deleted: map[string]bool{},
		exists:  map[string]bool{},
	}
	for _, name := range existing {
		c.exists[name] = true
	}
	return c
}

func (f *fakeDeviceTaintClient) Create(_ context.Context, name string, spec devicetaintrule.TaintSpec) error {
	f.created[name] = spec
	f.exists[name] = true
	return nil
}

func (f *fakeDeviceTaintClient) Delete(_ context.Context, name string) error {
	f.deleted[name] = true
	delete(f.exists, name)
	return nil
}

func (f *fakeDeviceTaintClient) Exists(_ context.Context, name string) (bool, error) {
	return f.exists[name], nil
}

func (f *fakeDeviceTaintClient) Version() string {
	return "fake"
}

var _ = Describe("GPU utility functions", func() {
	var (
		ctx    context.Context
		scheme *runtime.Scheme
	)
	BeforeEach(func() {
		GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_DRIVER_IMAGE_REPOSITORY_ALLOWLIST", "")
		GinkgoT().Setenv("NVIDIA_DRA_DRIVER_KUBELET_PLUGIN_IMAGE_REPOSITORY_ALLOWLIST", "")
		ctx = context.Background()
		scheme = runtime.NewScheme()
		Expect(corev1.AddToScheme(scheme)).To(Succeed())
		Expect(resourcev1.AddToScheme(scheme)).To(Succeed())
		Expect(gpuv1.AddToScheme(scheme)).To(Succeed())
		Expect(crov1alpha1.AddToScheme(scheme)).To(Succeed())
	})
	Describe("nvidiaDRADriverNamespace", func() {
		It("returns the default namespace when the environment variable is unset", func() {
			GinkgoT().Setenv("NVIDIA_DRA_DRIVER_NAMESPACE", "")
			Expect(os.Unsetenv("NVIDIA_DRA_DRIVER_NAMESPACE")).To(Succeed())

			Expect(nvidiaDRADriverNamespace()).To(Equal("dra-driver-nvidia-gpu"))
		})

		It("returns the default namespace when the environment variable is empty", func() {
			GinkgoT().Setenv("NVIDIA_DRA_DRIVER_NAMESPACE", "")

			Expect(nvidiaDRADriverNamespace()).To(Equal("dra-driver-nvidia-gpu"))
		})

		It("returns the configured namespace when the environment variable is non-empty", func() {
			GinkgoT().Setenv("NVIDIA_DRA_DRIVER_NAMESPACE", "custom-ns")

			Expect(nvidiaDRADriverNamespace()).To(Equal("custom-ns"))
		})
	})

	Describe("AccountedAppInfo", func() {
		It("returns formated add info", func() {
			acc_app_info := AccountedAppInfo{
				GPUUUID:     "123456789",
				ProcessName: "process1",
			}
			result := acc_app_info.String()
			Expect(result).To(Equal("GPUUUID: '123456789', ProcessName: 'process1'"))
		})
	})
	Describe("NvidiaGpuOperatorNamespace", func() {
		It("returns the default namespace when the environment variable is unset", func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_NAMESPACE", "")
			Expect(os.Unsetenv("NVIDIA_GPU_OPERATOR_NAMESPACE")).To(Succeed())

			Expect(NvidiaGpuOperatorNamespace()).To(Equal("gpu-operator"))
		})

		It("returns the default namespace when the environment variable is empty", func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_NAMESPACE", "")

			Expect(NvidiaGpuOperatorNamespace()).To(Equal("gpu-operator"))
		})

		It("returns the configured namespace when the environment variable is non-empty", func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_NAMESPACE", "custom-ns")

			Expect(NvidiaGpuOperatorNamespace()).To(Equal("custom-ns"))
		})
	})

	Describe("nvidiaGPUOperatorDriverImageRepositoryAllowlist", func() {
		It("returns the default repositories when the environment variable is unset", func() {
			Expect(os.Unsetenv("NVIDIA_GPU_OPERATOR_DRIVER_IMAGE_REPOSITORY_ALLOWLIST")).To(Succeed())

			Expect(nvidiaGPUOperatorDriverImageRepositoryAllowlist()).To(Equal([]string{
				"nvcr.io/nvidia/driver",
				"registry.suse.com/third-party/nvidia/driver",
			}))
		})

		It("returns the default repositories when the environment variable is empty", func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_DRIVER_IMAGE_REPOSITORY_ALLOWLIST", "")

			Expect(nvidiaGPUOperatorDriverImageRepositoryAllowlist()).To(Equal([]string{
				"nvcr.io/nvidia/driver",
				"registry.suse.com/third-party/nvidia/driver",
			}))
		})

		It("returns the configured repositories as a slice when the environment variable is non-empty", func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_DRIVER_IMAGE_REPOSITORY_ALLOWLIST", "nvcr.io/nvidia/driver,registry.example.com/nvidia/driver")

			Expect(nvidiaGPUOperatorDriverImageRepositoryAllowlist()).To(Equal([]string{"nvcr.io/nvidia/driver", "registry.example.com/nvidia/driver"}))
		})

		It("trims surrounding whitespace from each configured repository", func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_DRIVER_IMAGE_REPOSITORY_ALLOWLIST", "\t nvcr.io/nvidia/driver , registry.example.com/nvidia/driver \n")

			allowedRepositories := nvidiaGPUOperatorDriverImageRepositoryAllowlist()

			Expect(allowedRepositories).To(Equal([]string{"nvcr.io/nvidia/driver", "registry.example.com/nvidia/driver"}))
			Expect(isImageRepositoryAllowed("registry.example.com/nvidia/driver:latest", allowedRepositories)).To(BeTrue())
		})
	})

	Describe("nvidiaDRADriverKubeletPluginImageRepositoryAllowlist", func() {
		It("returns the default repositories when the environment variable is unset", func() {
			Expect(os.Unsetenv("NVIDIA_DRA_DRIVER_KUBELET_PLUGIN_IMAGE_REPOSITORY_ALLOWLIST")).To(Succeed())

			Expect(nvidiaDRADriverKubeletPluginImageRepositoryAllowlist()).To(Equal([]string{
				"registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu",
				"nvcr.io/nvidia/dra-driver-nvidia-gpu",
			}))
		})

		It("returns the default repositories when the environment variable is empty", func() {
			GinkgoT().Setenv("NVIDIA_DRA_DRIVER_KUBELET_PLUGIN_IMAGE_REPOSITORY_ALLOWLIST", "")

			Expect(nvidiaDRADriverKubeletPluginImageRepositoryAllowlist()).To(Equal([]string{
				"registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu",
				"nvcr.io/nvidia/dra-driver-nvidia-gpu",
			}))
		})

		It("returns the configured repositories as a slice when the environment variable is non-empty", func() {
			GinkgoT().Setenv("NVIDIA_DRA_DRIVER_KUBELET_PLUGIN_IMAGE_REPOSITORY_ALLOWLIST", "registry.example.com/dra,registry.example.com/dra-backup")

			Expect(nvidiaDRADriverKubeletPluginImageRepositoryAllowlist()).To(Equal([]string{"registry.example.com/dra", "registry.example.com/dra-backup"}))
		})

		It("trims surrounding whitespace from each configured repository", func() {
			GinkgoT().Setenv("NVIDIA_DRA_DRIVER_KUBELET_PLUGIN_IMAGE_REPOSITORY_ALLOWLIST", "\t registry.example.com/dra , registry.example.com/dra-backup \n")

			allowedRepositories := nvidiaDRADriverKubeletPluginImageRepositoryAllowlist()

			Expect(allowedRepositories).To(Equal([]string{"registry.example.com/dra", "registry.example.com/dra-backup"}))
			Expect(isImageRepositoryAllowed("registry.example.com/dra-backup:latest", allowedRepositories)).To(BeTrue())
		})
	})

	Describe("isImageRepositoryAllowed", func() {
		DescribeTable("checks the image repository", func(allowlist, image string, allowed bool) {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_DRIVER_IMAGE_REPOSITORY_ALLOWLIST", allowlist)

			Expect(isImageRepositoryAllowed(image, nvidiaGPUOperatorDriverImageRepositoryAllowlist())).To(Equal(allowed))
		},
			Entry("accepts an Ubuntu tag on the NVIDIA repository", "", "nvcr.io/nvidia/driver:595.91.07-ubuntu26.04", true),
			Entry("accepts an RHEL tag on the NVIDIA repository", "", "nvcr.io/nvidia/driver:595.91.07-rhel9", true),
			Entry("accepts an RHCOS tag on the NVIDIA repository", "", "nvcr.io/nvidia/driver:595.91.07-rhcos4.18", true),
			Entry("accepts a digest on the NVIDIA repository", "", "nvcr.io/nvidia/driver@sha256:e243d778bd83de47668e7629d78f673317a130fedc99941be12aad7fc6bdfa85", true),
			Entry("accepts a precompiled SLES tag on the SUSE repository", "", "registry.suse.com/third-party/nvidia/driver:595-6.12.0-1-default-sles16.0", true),
			Entry("accepts a non-precompiled SLES tag on the SUSE repository", "", "registry.suse.com/third-party/nvidia/driver:580.82.07-sles15.7", true),
			Entry("rejects the SUSE repository prefix without the driver image name", "", "registry.suse.com/third-party/nvidia:595-sles16.0", false),
			Entry("rejects a SUSE repository with a matching prefix", "", "registry.suse.com/third-party/nvidia/driver-fake:latest", false),
			Entry("rejects a SUSE repository with an extra path segment", "", "registry.suse.com/third-party/nvidia/driver/fake:latest", false),
			Entry("accepts a repository from a comma-separated list", "nvcr.io/nvidia/driver,registry.example.com/nvidia/driver", "registry.example.com/nvidia/driver:595.91.07", true),
			Entry("uses the configured list instead of the default", "registry.example.com/nvidia/driver", "nvcr.io/nvidia/driver:595.91.07", false),
			Entry("rejects a repository with a matching prefix", "", "nvcr.io/nvidia/driver-fake:latest", false),
			Entry("rejects an empty image", "", "", false),
		)
	})

	Describe("EnsureGPUDriverEnabled", func() {
		It("returns nil when the driver is enabled", func() {
			policy := &gpuv1.ClusterPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-cluster-policy"},
				Spec:       gpuv1.ClusterPolicySpec{Driver: gpuv1.DriverSpec{Enabled: ptr.To(true)}},
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(policy).Build()

			err := EnsureGPUDriverEnabled(ctx, c)

			Expect(err).NotTo(HaveOccurred())
		})

		It("returns an error when the driver is disabled", func() {
			policy := &gpuv1.ClusterPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-cluster-policy"},
				Spec:       gpuv1.ClusterPolicySpec{Driver: gpuv1.DriverSpec{Enabled: ptr.To(false)}},
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(policy).Build()

			err := EnsureGPUDriverEnabled(ctx, c)

			Expect(err).To(MatchError("NVIDIA driver is not enabled. Please set ClusterPolicy's driver.enabled to true"))
		})

		It("returns the ClusterPolicy API error", func() {
			listErr := errors.New("failed to retrieve ClusterPolicy")
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
						return listErr
					},
				}).Build()

			err := EnsureGPUDriverEnabled(ctx, c)

			Expect(err).To(MatchError("failed to get ClusterPolicy: failed to retrieve ClusterPolicy"))
			Expect(errors.Is(err, listErr)).To(BeTrue())
		})

		It("returns a GPU Operator installation error when no ClusterPolicy exists", func() {
			c := fake.NewClientBuilder().WithScheme(scheme).Build()

			err := EnsureGPUDriverEnabled(ctx, c)

			Expect(err).To(HaveOccurred())
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			Expect(err.Error()).To(ContainSubstring("ClusterPolicy CR was not found. Please install GPU Operator:"))
		})
	})
	Describe("getClusterPolicy", func() {
		It("returns the ClusterPolicy when exists", func() {

			policy := &gpuv1.ClusterPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-cluster-policy"},
			}
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(policy).
				Build()

			got, err := getClusterPolicy(ctx, c)

			Expect(err).NotTo(HaveOccurred())
			Expect(got).NotTo(BeNil())
			Expect(got.Name).To(Equal("gpu-cluster-policy"))
		})

		It("returns a NotFound error when no policy exists", func() {
			c := fake.NewClientBuilder().WithScheme(scheme).Build()

			got, err := getClusterPolicy(ctx, c)

			Expect(got).To(BeNil())
			Expect(err).To(HaveOccurred())
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
		})
	})
	Describe("CheckGPUVisible", func() {
		It("return true when GPU is visible (device resource type DRA)", func() {
			deviceUUID := "device-uuid"
			resourceSlice := testResourceSlice(&deviceUUID)
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(resourceSlice).
				Build()

			resource := testComposableResource(deviceUUID)
			result, err := CheckGPUVisible(ctx, c, nil, nil, "DRA", resource)
			Expect(result).To(BeTrue())
			Expect(err).NotTo(HaveOccurred())
		})
		It("return false when no GPU is visible (device resource type DRA)", func() {
			deviceUUID := "device-uuid"
			resourceSlice := testResourceSlice(&deviceUUID)
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(resourceSlice).
				Build()

			resource := testComposableResource("different-device-uuid")
			result, err := CheckGPUVisible(ctx, c, nil, nil, "DRA", resource)
			Expect(result).To(BeFalse())
			Expect(err).To(BeNil())
		})
		It("returns an error for a non-DRA resource type when the NVIDIA pod is missing", func() {
			Expect(corev1.AddToScheme(scheme)).To(Succeed())
			c := fake.NewClientBuilder().WithScheme(scheme).Build()
			resource := testComposableResource("device-uuid")

			result, err := CheckGPUVisible(ctx, c, nil, nil, "NOtDRA", resource)

			Expect(result).To(BeFalse())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("nvidia-driver-daemonset pod is not found on node worker-1"))
		})
	})

	Describe("CreateDeviceTaint", func() {
		It("creates a DeviceTaintRule ", func() {
			deviceUUID := "device-uuid"
			resourceSlice := testResourceSlice(&deviceUUID)
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(resourceSlice).
				Build()

			dtrClient := newFakeDeviceTaintClient()
			resource := testComposableResource(deviceUUID)

			Expect(CreateDeviceTaint(ctx, c, dtrClient, resource)).To(Succeed())

			Expect(dtrClient.created).To(HaveKey("gpu-0-taint"))
			Expect(dtrClient.created["gpu-0-taint"]).To(Equal(devicetaintrule.TaintSpec{
				Driver: "nvidia",
				Pool:   "test1",
				Device: "gpu-0",
				Key:    "k8s.io/device-uuid",
				Value:  deviceUUID,
				Effect: "NoSchedule",
			}))
		})
		It("skip creating DeviceTaintRule:", func() {
			deviceUUID := "device-uuid"
			resourceSlice := &resourcev1.ResourceSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name: "resourceslice-test",
				},
				Spec: resourcev1.ResourceSliceSpec{
					Driver: "nvidia",
					Pool: resourcev1.ResourcePool{
						Name: "test1",
					},
				},
			}
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(resourceSlice).
				Build()
			dtrClient := newFakeDeviceTaintClient()
			resource := testComposableResource(deviceUUID)

			Expect(CreateDeviceTaint(ctx, c, dtrClient, resource)).To(Succeed())
			Expect(dtrClient.created).To(BeEmpty())
		})
	})

	Describe("DeleteDeviceTaint", func() {
		It("delete the DeviceTaintRule", func() {
			dtrClient := newFakeDeviceTaintClient("gpu-0-taint")
			resource := &crov1alpha1.ComposableResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-0"},
			}

			Expect(DeleteDeviceTaint(ctx, dtrClient, resource)).To(Succeed())
			Expect(dtrClient.deleted).To(HaveKey("gpu-0-taint"))
			Expect(dtrClient.exists["gpu-0-taint"]).To(BeFalse())
		})
		It("DeviceTaintRule not exists", func() {
			dtrClient := newFakeDeviceTaintClient()
			resource := &crov1alpha1.ComposableResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-0"},
			}

			Expect(DeleteDeviceTaint(ctx, dtrClient, resource)).To(Succeed())
			Expect(dtrClient.deleted).To(HaveKey("gpu-0-taint"))
		})
	})

	Describe("HasDeviceTaint", func() {
		It("returns true when the DeviceTaintRule exists", func() {
			dtrClient := newFakeDeviceTaintClient("gpu-0-taint")
			resource := &crov1alpha1.ComposableResource{ObjectMeta: metav1.ObjectMeta{Name: "gpu-0"}}

			hasTaint, err := HasDeviceTaint(ctx, dtrClient, resource)

			Expect(err).NotTo(HaveOccurred())
			Expect(hasTaint).To(BeTrue())
		})

		It("returns false when the DeviceTaintRule does not exist", func() {
			dtrClient := newFakeDeviceTaintClient()
			resource := &crov1alpha1.ComposableResource{ObjectMeta: metav1.ObjectMeta{Name: "gpu-0"}}

			hasTaint, err := HasDeviceTaint(ctx, dtrClient, resource)

			Expect(err).NotTo(HaveOccurred())
			Expect(hasTaint).To(BeFalse())
		})
	})

	Describe("getChrootCacheKey", func() {
		It("returns ChrootCacheKey", func() {
			pod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)

			result := getChrootCacheKey("worker-1", pod)

			Expect(result).To(Equal("worker-1|gpu-operator|nvidia-driver-daemonset-test"))
		})

	})
	Describe("FindReadyNvidiaDriverPod", func() {
		BeforeEach(func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_NAMESPACE", "gpu-operator")
		})

		It("does not return a pod when the driver label does not match", func() {
			driverPod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)
			driverPod.Labels["app.kubernetes.io/component"] = "other-component"
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(driverPod).Build()

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(err).NotTo(HaveOccurred())
			Expect(pod).To(BeNil())
			Expect(matchingPodExists).To(BeFalse())
			Expect(reason).To(Equal("nvidia-driver-daemonset pod is not found on node worker-1"))
		})

		DescribeTable("checks the driver pod name prefix", func(name string, expectedFound bool) {
			driverPod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)
			driverPod.Name = name
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(driverPod).Build()

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(err).NotTo(HaveOccurred())
			Expect(matchingPodExists).To(Equal(expectedFound))
			if expectedFound {
				Expect(pod).NotTo(BeNil())
				Expect(pod.Name).To(Equal(name))
				Expect(reason).To(BeEmpty())
			} else {
				Expect(pod).To(BeNil())
				Expect(reason).To(Equal("nvidia-driver-daemonset pod is not found on node worker-1"))
			}
		},
			Entry("accepts an OpenShift driver pod with an RHCOS version suffix", "nvidia-driver-daemonset-418.94.202411051619-0-abcde", true),
			Entry("does not return a pod when the pod name does not match the expected prefix", "nvidia-driver-daemonsetfake-test", false),
		)

		It("returns an error when the driver pod has no containers", func() {
			driverPod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)
			driverPod.Spec.Containers = nil
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(driverPod).Build()

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(matchingPodExists).To(BeFalse())
			Expect(err).To(MatchError(reason))
			Expect(pod).To(BeNil())
			Expect(reason).To(Equal("nvidia-driver-daemonset pod rejected on node worker-1: pod has no containers"))
		})

		It("returns an error when the driver image is not allowed", func() {
			driverPod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)
			driverPod.Spec.Containers[0].Image = "nvcr.io/nvidia/driver-fake:latest"
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(driverPod).Build()

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(matchingPodExists).To(BeFalse())
			Expect(err).To(MatchError(reason))
			Expect(pod).To(BeNil())
			Expect(reason).To(Equal("nvidia-driver-daemonset pod rejected on node worker-1: image \"nvcr.io/nvidia/driver-fake:latest\" is not allowed"))
		})

		It("continues past a pod with a disallowed image to find a ready pod with an allowed image", func() {
			untrustedPod := testPod("worker-1", corev1.PodRunning, corev1.ConditionFalse)
			untrustedPod.Name = "nvidia-driver-daemonset-a-untrusted"
			untrustedPod.Spec.Containers[0].Image = "nvcr.io/nvidia/driver-fake:latest"
			trustedPod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)
			trustedPod.Name = "nvidia-driver-daemonset-z-trusted"
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(untrustedPod, trustedPod).Build()
			podList := &corev1.PodList{}
			Expect(c.List(ctx, podList)).To(Succeed())
			Expect(podList.Items[0].Name).To(Equal(untrustedPod.Name))

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(matchingPodExists).To(BeTrue())
			Expect(err).NotTo(HaveOccurred())
			Expect(reason).To(BeEmpty())
			Expect(pod).NotTo(BeNil())
			Expect(pod.Name).To(Equal(trustedPod.Name))
		})

		It("returns a running and ready driver pod that uses the SUSE driver image", func() {
			driverPod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)
			driverPod.Spec.Containers[0].Image = "registry.suse.com/third-party/nvidia/driver:595-6.12.0-1-default-sles16.0"
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(driverPod).Build()

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(err).NotTo(HaveOccurred())
			Expect(matchingPodExists).To(BeTrue())
			Expect(reason).To(BeEmpty())
			Expect(pod).NotTo(BeNil())
			Expect(pod.Name).To(Equal(driverPod.Name))
		})

		It("returns an empty reason and the list error when the API request fails", func() {
			listErr := errors.New("failed to retrieve pods")
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
						return listErr
					},
				}).Build()

			pod, reason, _, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(pod).To(BeNil())
			Expect(reason).To(BeEmpty())
			Expect(err).To(MatchError("failed to list pods: failed to retrieve pods"))
			Expect(errors.Is(err, listErr)).To(BeTrue())
		})

		It("returns a not found reason when no driver pod exists", func() {
			c := fake.NewClientBuilder().WithScheme(scheme).Build()

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(matchingPodExists).To(BeFalse())
			Expect(pod).To(BeNil())
			Expect(reason).To(Equal("nvidia-driver-daemonset pod is not found on node worker-1"))
			Expect(err).NotTo(HaveOccurred())
		})

		It("returns a not running reason when the driver pod is pending", func() {
			driverPod := testPod("worker-1", corev1.PodPending, corev1.ConditionTrue)
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(driverPod).Build()

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(matchingPodExists).To(BeTrue())
			Expect(pod).To(BeNil())
			Expect(reason).To(Equal("nvidia-driver-daemonset pod is not running on node worker-1"))
			Expect(err).NotTo(HaveOccurred())
		})

		It("returns a not ready reason when the running driver pod is not ready", func() {
			driverPod := testPod("worker-1", corev1.PodRunning, corev1.ConditionFalse)
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(driverPod).Build()

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(matchingPodExists).To(BeTrue())
			Expect(pod).To(BeNil())
			Expect(reason).To(Equal("nvidia-driver-daemonset pod is not ready on node worker-1"))
			Expect(err).NotTo(HaveOccurred())
		})

		It("returns the running and ready driver pod with an empty reason", func() {
			driverPod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(driverPod).Build()

			pod, reason, matchingPodExists, err := FindReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(matchingPodExists).To(BeTrue())
			Expect(err).NotTo(HaveOccurred())
			Expect(reason).To(BeEmpty())
			Expect(pod).NotTo(BeNil())
			Expect(pod.Name).To(Equal(driverPod.Name))
			Expect(pod.Namespace).To(Equal(driverPod.Namespace))
			Expect(pod.Spec).To(Equal(driverPod.Spec))
			Expect(pod.Status).To(Equal(driverPod.Status))
		})
	})

	Describe("CheckNoGPULoads", func() {
		var (
			c            client.Client
			policy       *gpuv1.ClusterPolicy
			clientset    *kubernetes.Clientset
			restConfig   *rest.Config
			nodeRequests atomic.Int32
			execRequests atomic.Int32
		)

		BeforeEach(func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_NAMESPACE", "gpu-operator")
			policy = &gpuv1.ClusterPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-cluster-policy"},
				Spec:       gpuv1.ClusterPolicySpec{Driver: gpuv1.DriverSpec{Enabled: ptr.To(true)}},
			}
			c = fake.NewClientBuilder().WithScheme(scheme).WithObjects(policy).Build()
			nodeRequests.Store(0)
			execRequests.Store(0)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/worker-1":
					nodeRequests.Add(1)
					http.NotFound(w, r)
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/gpu-operator/pods/nvidia-driver-daemonset-test/exec":
					execRequests.Add(1)
					w.WriteHeader(http.StatusForbidden)
					_ = json.NewEncoder(w).Encode(metav1.Status{
						TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
						Status:   metav1.StatusFailure, Reason: metav1.StatusReasonForbidden,
						Message: "test stopped at GPU command execution", Code: http.StatusForbidden,
					})
				default:
					http.NotFound(w, r)
				}
			}))
			DeferCleanup(server.Close)
			restConfig = &rest.Config{Host: server.URL}
			var err error
			clientset, err = kubernetes.NewForConfig(restConfig)
			Expect(err).NotTo(HaveOccurred())
		})

		DescribeTable("returns an error without executing GPU commands or checking node labels",
			func(phase corev1.PodPhase, ready corev1.ConditionStatus, image, expectedError string) {
				pod := testPod("worker-1", phase, ready)
				pod.Spec.Containers[0].Image = image
				Expect(c.Create(ctx, pod)).To(Succeed())

				Expect(CheckNoGPULoads(ctx, c, clientset, restConfig, "worker-1", nil)).To(MatchError(expectedError))
				Expect(nodeRequests.Load()).To(BeZero())
				Expect(execRequests.Load()).To(BeZero())
			},
			Entry("when the driver image is not allowed", corev1.PodRunning, corev1.ConditionTrue, "busybox:latest", `nvidia-driver-daemonset pod rejected on node worker-1: image "busybox:latest" is not allowed`),
			Entry("when the driver pod is not running", corev1.PodPending, corev1.ConditionTrue, "nvcr.io/nvidia/driver", "nvidia-driver-daemonset pod is not running on node worker-1"),
			Entry("when the running driver pod is not ready", corev1.PodRunning, corev1.ConditionFalse, "nvcr.io/nvidia/driver", "nvidia-driver-daemonset pod is not ready on node worker-1"),
		)

		It("returns the Pod API error without checking node labels or executing GPU commands", func() {
			listErr := errors.New("failed to retrieve pods")
			c = fake.NewClientBuilder().WithScheme(scheme).WithObjects(policy).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if _, ok := list.(*corev1.PodList); ok {
							return listErr
						}
						return c.List(ctx, list, opts...)
					},
				}).Build()

			Expect(errors.Is(CheckNoGPULoads(ctx, c, clientset, restConfig, "worker-1", nil), listErr)).To(BeTrue())
			Expect(nodeRequests.Load()).To(BeZero())
			Expect(execRequests.Load()).To(BeZero())
		})

		It("skips the GPU load check when no driver pod exists", func() {
			Expect(CheckNoGPULoads(ctx, c, clientset, restConfig, "worker-1", nil)).To(Succeed())
			Expect(nodeRequests.Load()).To(BeZero())
			Expect(execRequests.Load()).To(BeZero())
		})

		It("continues to GPU command execution when the driver pod is running and ready", func() {
			Expect(c.Create(ctx, testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue))).To(Succeed())

			loadErr := CheckNoGPULoads(ctx, c, clientset, restConfig, "worker-1", nil)
			Expect(loadErr).To(HaveOccurred())
			Expect(loadErr.Error()).To(ContainSubstring("test stopped at GPU command execution"))
			Expect(execRequests.Load()).To(Equal(int32(1)))
			Expect(nodeRequests.Load()).To(BeZero())
		})
	})

	Describe("DrainGPU", func() {
		var (
			c               client.Client
			policy          *gpuv1.ClusterPolicy
			clientset       *kubernetes.Clientset
			restConfig      *rest.Config
			node            *corev1.Node
			nodeLookupFails bool
			nodeRequests    atomic.Int32
			execRequests    atomic.Int32
		)

		BeforeEach(func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_NAMESPACE", "gpu-operator")
			policy = &gpuv1.ClusterPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-cluster-policy"},
				Spec:       gpuv1.ClusterPolicySpec{Driver: gpuv1.DriverSpec{Enabled: ptr.To(true)}},
			}
			c = fake.NewClientBuilder().WithScheme(scheme).WithObjects(policy).Build()
			node = &corev1.Node{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
				ObjectMeta: metav1.ObjectMeta{Name: "worker-1"},
			}
			nodeLookupFails = false
			nodeRequests.Store(0)
			execRequests.Store(0)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/worker-1":
					nodeRequests.Add(1)
					if nodeLookupFails {
						w.WriteHeader(http.StatusNotFound)
						_ = json.NewEncoder(w).Encode(metav1.Status{
							TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
							Status:   metav1.StatusFailure, Reason: metav1.StatusReasonNotFound,
							Message: "target node not found", Code: http.StatusNotFound,
						})
						return
					}
					_ = json.NewEncoder(w).Encode(node)
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/gpu-operator/pods/nvidia-driver-daemonset-test/exec":
					execRequests.Add(1)
					w.WriteHeader(http.StatusForbidden)
					_ = json.NewEncoder(w).Encode(metav1.Status{
						TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
						Status:   metav1.StatusFailure, Reason: metav1.StatusReasonForbidden,
						Message: "test stopped at GPU command execution", Code: http.StatusForbidden,
					})
				default:
					http.NotFound(w, r)
				}
			}))
			DeferCleanup(server.Close)
			restConfig = &rest.Config{Host: server.URL}
			var err error
			clientset, err = kubernetes.NewForConfig(restConfig)
			Expect(err).NotTo(HaveOccurred())
		})

		DescribeTable("returns an error without executing GPU commands or checking node labels",
			func(phase corev1.PodPhase, ready corev1.ConditionStatus, image, expectedError string) {
				pod := testPod("worker-1", phase, ready)
				pod.Spec.Containers[0].Image = image
				Expect(c.Create(ctx, pod)).To(Succeed())

				Expect(DrainGPU(ctx, c, clientset, restConfig, "worker-1", "gpu-uuid", "DRA")).To(MatchError(expectedError))
				Expect(nodeRequests.Load()).To(BeZero())
				Expect(execRequests.Load()).To(BeZero())
			},
			Entry("when the driver image is not allowed", corev1.PodRunning, corev1.ConditionTrue, "busybox:latest", `nvidia-driver-daemonset pod rejected on node worker-1: image "busybox:latest" is not allowed`),
			Entry("when the driver pod is not running", corev1.PodPending, corev1.ConditionTrue, "nvcr.io/nvidia/driver", "nvidia-driver-daemonset pod is not running on node worker-1"),
			Entry("when the running driver pod is not ready", corev1.PodRunning, corev1.ConditionFalse, "nvcr.io/nvidia/driver", "nvidia-driver-daemonset pod is not ready on node worker-1"),
		)

		It("returns the Pod API error without checking node labels or executing GPU commands", func() {
			listErr := errors.New("failed to retrieve pods")
			c = fake.NewClientBuilder().WithScheme(scheme).WithObjects(policy).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if _, ok := list.(*corev1.PodList); ok {
							return listErr
						}
						return c.List(ctx, list, opts...)
					},
				}).Build()

			Expect(errors.Is(DrainGPU(ctx, c, clientset, restConfig, "worker-1", "gpu-uuid", "DRA"), listErr)).To(BeTrue())
			Expect(nodeRequests.Load()).To(BeZero())
			Expect(execRequests.Load()).To(BeZero())
		})

		DescribeTable("checks node labels when no driver pod exists during DRA drain", func(labels map[string]string, skipDrain bool) {
			node.Labels = labels

			err := DrainGPU(ctx, c, clientset, restConfig, "worker-1", "gpu-uuid", "DRA")

			if skipDrain {
				Expect(err).NotTo(HaveOccurred())
			} else {
				Expect(err).To(MatchError("nvidia-driver-daemonset pod is not found on node worker-1"))
			}
			Expect(nodeRequests.Load()).To(Equal(int32(1)))
			Expect(execRequests.Load()).To(BeZero())
		},
			Entry("skips drain when both labels are absent", map[string]string(nil), true),
			Entry("skips drain when both labels are false", map[string]string{"feature.node.kubernetes.io/pci-10de.present": "false", "nvidia.com/gpu.present": "false"}, true),
			Entry("returns an error when the PCI label is true", map[string]string{"feature.node.kubernetes.io/pci-10de.present": "true"}, false),
			Entry("returns an error when the GPU label is true", map[string]string{"nvidia.com/gpu.present": "true"}, false),
		)

		It("returns the node lookup error when no driver pod exists during DRA drain", func() {
			nodeLookupFails = true

			err := DrainGPU(ctx, c, clientset, restConfig, "worker-1", "gpu-uuid", "DRA")

			Expect(apierrors.IsNotFound(err)).To(BeTrue())
			Expect(nodeRequests.Load()).To(Equal(int32(1)))
			Expect(execRequests.Load()).To(BeZero())
		})

		It("continues to GPU command execution when the driver pod is running and ready", func() {
			Expect(c.Create(ctx, testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue))).To(Succeed())

			drainErr := DrainGPU(ctx, c, clientset, restConfig, "worker-1", "gpu-uuid", "DRA")
			Expect(drainErr).To(HaveOccurred())
			Expect(drainErr.Error()).To(ContainSubstring("test stopped at GPU command execution"))
			Expect(execRequests.Load()).To(Equal(int32(1)))
			Expect(nodeRequests.Load()).To(BeZero())
		})
	})

	Describe("getDRAKubeletPluginPod", func() {
		var (
			pod       *corev1.Pod
			clientset *kubernetesfake.Clientset
		)

		BeforeEach(func() {
			GinkgoT().Setenv("NVIDIA_DRA_DRIVER_NAMESPACE", "custom-dra-namespace")
			pod = &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: nvidiaDRAKubeletPluginName + "-test", Namespace: "custom-dra-namespace",
					Labels: map[string]string{"app.kubernetes.io/name": nvidiaDRADriverName},
				},
				Spec: corev1.PodSpec{
					NodeName: "worker-1",
					Containers: []corev1.Container{{
						Name: "gpus", Image: "registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu:v0.4.0",
					}},
				},
			}
			clientset = kubernetesfake.NewSimpleClientset(pod)
		})

		It("does not return a pod when the DRA plugin label does not match", func() {
			pod.Labels["app.kubernetes.io/name"] = "other-plugin"
			clientset = kubernetesfake.NewSimpleClientset(pod)

			found, err := getDRAKubeletPluginPod(ctx, clientset, "worker-1")

			Expect(err).NotTo(HaveOccurred())
			Expect(found).To(BeNil())
		})

		It("does not return a pod when the pod name does not match the expected prefix", func() {
			pod.Name = nvidiaDRAKubeletPluginName + "fake-test"
			clientset = kubernetesfake.NewSimpleClientset(pod)

			found, err := getDRAKubeletPluginPod(ctx, clientset, "worker-1")

			Expect(err).NotTo(HaveOccurred())
			Expect(found).To(BeNil())
		})

		DescribeTable("checks the DRA plugin image repositories", func(containers []corev1.Container, expectedRejectionReason string) {
			pod.Spec.Containers = containers
			clientset = kubernetesfake.NewSimpleClientset(pod)

			found, err := getDRAKubeletPluginPod(ctx, clientset, "worker-1")

			if expectedRejectionReason == "" {
				Expect(err).NotTo(HaveOccurred())
				Expect(found).NotTo(BeNil())
				Expect(found.Name).To(Equal(pod.Name))
				Expect(found.Namespace).To(Equal(pod.Namespace))
			} else {
				Expect(err).To(MatchError("DRA kubelet plugin pod rejected on node worker-1: " + expectedRejectionReason))
				Expect(found).To(BeNil())
			}
		},
			Entry("returns a pod when both plugin containers use the default repository", []corev1.Container{
				{Name: "compute-domains", Image: "registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu:v0.4.0"},
				{Name: "gpus", Image: "registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu:v0.4.0"},
			}, ""),
			Entry("returns a pod when both plugin containers use the NGC repository", []corev1.Container{
				{Name: "compute-domains", Image: "nvcr.io/nvidia/dra-driver-nvidia-gpu:v0.4.1"},
				{Name: "gpus", Image: "nvcr.io/nvidia/dra-driver-nvidia-gpu:v0.4.1"},
			}, ""),
			Entry("returns a pod with the NGC image and digest", []corev1.Container{{Name: "gpus", Image: "nvcr.io/nvidia/dra-driver-nvidia-gpu@sha256:e243d778bd83de47668e7629d78f673317a130fedc99941be12aad7fc6bdfa85"}}, ""),
			Entry("returns an error when the NGC image has a matching prefix", []corev1.Container{{Name: "gpus", Image: "nvcr.io/nvidia/dra-driver-nvidia-gpu-fake:latest"}}, `container "gpus" image "nvcr.io/nvidia/dra-driver-nvidia-gpu-fake:latest" is not allowed`),
			Entry("returns an error when the image is the GPU driver image", []corev1.Container{{Name: "gpus", Image: "nvcr.io/nvidia/driver:595.91.07-ubuntu26.04"}}, `container "gpus" image "nvcr.io/nvidia/driver:595.91.07-ubuntu26.04" is not allowed`),
			Entry("returns a pod with the Kubernetes image and digest", []corev1.Container{{Name: "gpus", Image: "registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu@sha256:e243d778bd83de47668e7629d78f673317a130fedc99941be12aad7fc6bdfa85"}}, ""),
			Entry("returns an error when the image is not allowed", []corev1.Container{{Name: "gpus", Image: "registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu-fake:latest"}}, `container "gpus" image "registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu-fake:latest" is not allowed`),
			Entry("returns an error when the pod has no containers", nil, "pod has no containers"),
			Entry("returns an error when another container has a disallowed image", []corev1.Container{
				{Name: "compute-domains", Image: "registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu:v0.4.0"},
				{Name: "gpus", Image: "busybox:latest"},
			}, `container "gpus" image "busybox:latest" is not allowed`),
		)

		It("uses the configured repositories instead of the defaults", func() {
			GinkgoT().Setenv("NVIDIA_DRA_DRIVER_KUBELET_PLUGIN_IMAGE_REPOSITORY_ALLOWLIST", "registry.example.com/dra")
			found, err := getDRAKubeletPluginPod(ctx, clientset, "worker-1")
			Expect(err).To(MatchError(`DRA kubelet plugin pod rejected on node worker-1: container "gpus" image "registry.k8s.io/dra-driver-nvidia/dra-driver-nvidia-gpu:v0.4.0" is not allowed`))
			Expect(found).To(BeNil())

			pod.Spec.Containers[0].Image = "registry.example.com/dra:v0.5.1"
			clientset = kubernetesfake.NewSimpleClientset(pod)
			found, err = getDRAKubeletPluginPod(ctx, clientset, "worker-1")
			Expect(err).NotTo(HaveOccurred())
			Expect(found).NotTo(BeNil())
			Expect(found.Name).To(Equal(pod.Name))
		})

		It("continues past a pod with a disallowed image to find a pod with an allowed image", func() {
			untrustedPod := pod.DeepCopy()
			untrustedPod.Name = nvidiaDRAKubeletPluginName + "-a-untrusted"
			untrustedPod.Spec.Containers[0].Image = "busybox:latest"
			clientset = kubernetesfake.NewSimpleClientset(untrustedPod, pod)

			found, err := getDRAKubeletPluginPod(ctx, clientset, "worker-1")

			Expect(err).NotTo(HaveOccurred())
			Expect(found).NotTo(BeNil())
			Expect(found.Name).To(Equal(pod.Name))
		})

		It("returns nil when no plugin pod exists", func() {
			clientset = kubernetesfake.NewSimpleClientset()

			found, err := getDRAKubeletPluginPod(ctx, clientset, "worker-1")

			Expect(err).NotTo(HaveOccurred())
			Expect(found).To(BeNil())
		})

		It("returns the error when listing DRA plugin pods fails", func() {
			listErr := errors.New("pod lookup failed")
			clientset.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, listErr
			})

			found, err := getDRAKubeletPluginPod(ctx, clientset, "worker-1")

			Expect(found).To(BeNil())
			Expect(err).To(MatchError("failed to list pods: pod lookup failed"))
		})
	})

	Describe("requireReadyNvidiaDriverPod", func() {
		BeforeEach(func() {
			GinkgoT().Setenv("NVIDIA_GPU_OPERATOR_NAMESPACE", "gpu-operator")
		})

		It("returns nil and the list error when the API request fails", func() {
			listErr := errors.New("failed to retrieve pods")
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
						return listErr
					},
				}).Build()

			driverpod, err := requireReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(driverpod).To(BeNil())
			Expect(err).To(MatchError("failed to list pods: failed to retrieve pods"))
			Expect(errors.Is(err, listErr)).To(BeTrue())
		})

		It("returns nil and a not found error when no driver pod exists", func() {
			c := fake.NewClientBuilder().WithScheme(scheme).Build()

			driverpod, err := requireReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(driverpod).To(BeNil())
			Expect(err).To(MatchError("nvidia-driver-daemonset pod is not found on node worker-1"))
		})

		It("returns error when the driver image is not allowed", func() {
			pod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)
			pod.Spec.Containers[0].Image = "busybox:latest"
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()

			driverpod, err := requireReadyNvidiaDriverPod(ctx, c, "worker-1")

			Expect(driverpod).To(BeNil())
			Expect(err).To(MatchError(`nvidia-driver-daemonset pod rejected on node worker-1: image "busybox:latest" is not allowed`))
		})

		It("returns the NVIDIA driver pod when it exists on the target node", func() {
			pod := testPod("worker-1", corev1.PodRunning, corev1.ConditionTrue)
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(pod).
				Build()

			driverpod, err := requireReadyNvidiaDriverPod(ctx, c, "worker-1")
			Expect(err).NotTo(HaveOccurred())
			Expect(driverpod).NotTo(BeNil())
			Expect(driverpod.Name).To(Equal("nvidia-driver-daemonset-test"))
			Expect(driverpod.Namespace).To(Equal(pod.Namespace))
			Expect(driverpod.Spec).To(Equal(pod.Spec))
			Expect(driverpod.Status).To(Equal(pod.Status))
		})
		It("returns error when pod is not ready", func() {
			pod := testPod("worker-1", corev1.PodRunning, corev1.ConditionFalse)
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(pod).
				Build()

			driverpod, err := requireReadyNvidiaDriverPod(ctx, c, "worker-1")
			Expect(err).To(HaveOccurred())
			Expect(driverpod).To(BeNil())
			Expect(err.Error()).To(ContainSubstring("nvidia-driver-daemonset pod is not ready on node worker-1"))
		})
		It("returns error when pod is in pending state", func() {
			pod := testPod("worker-1", corev1.PodPending, corev1.ConditionFalse)
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(pod).
				Build()

			driverpod, err := requireReadyNvidiaDriverPod(ctx, c, "worker-1")
			Expect(err).To(HaveOccurred())
			Expect(driverpod).To(BeNil())
			Expect(err.Error()).To(ContainSubstring("nvidia-driver-daemonset pod is not running on node worker-1"))
		})
		It("returns error when pod is not found on node", func() {
			pod := testPod("worker-2", corev1.PodRunning, corev1.ConditionTrue)
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(pod).
				Build()

			driverpod, err := requireReadyNvidiaDriverPod(ctx, c, "worker-1")
			Expect(driverpod).To(BeNil())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("nvidia-driver-daemonset pod is not found on node worker-1"))
		})
	})
})
