/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package workloadmixing

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	k8sbridgev1alpha1 "github.com/GoogleCloudPlatform/k8s-bridge/api/v1alpha1"
	"github.com/GoogleCloudPlatform/k8s-bridge/internal/controller/slurmjob"
	"github.com/GoogleCloudPlatform/k8s-bridge/internal/controller/workloadmixing/rules"
	"github.com/GoogleCloudPlatform/k8s-bridge/internal/metrics"
	"github.com/GoogleCloudPlatform/k8s-bridge/internal/utils/refresolver"
	slinkyv1beta1 "github.com/SlinkyProject/slurm-operator/api/v1beta1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
)

type staticRule struct {
	failure *rules.ValidationFailure
	err     error
}

func (s staticRule) Validate(_ context.Context, _ client.Reader, _ *k8sbridgev1alpha1.WorkloadMixing) (*rules.ValidationFailure, error) {
	return s.failure, s.err
}

func newUnstructuredLocalQueue(namespace, name string) *unstructured.Unstructured {
	lq := &unstructured.Unstructured{}
	lq.SetGroupVersionKind(refresolver.LocalQueueGVK)
	lq.SetNamespace(namespace)
	lq.SetName(name)
	return lq
}

func newUnstructuredWorkloadPriorityClass(name string, value int64) *unstructured.Unstructured {
	wpc := &unstructured.Unstructured{}
	wpc.SetGroupVersionKind(refresolver.WorkloadPriorityClassGVK)
	wpc.SetName(name)
	wpc.Object["value"] = value
	return wpc
}

func lookupWorkloadMixingAvailableGauge(namespace, name string) (float64, bool) {
	ch := make(chan prometheus.Metric, 32)
	go func() {
		metrics.WorkloadMixingAvailable.Collect(ch)
		close(ch)
	}()

	for m := range ch {
		var pb dto.Metric
		ExpectWithOffset(1, m.Write(&pb)).To(Succeed())
		var gotNS, gotWM string
		for _, lp := range pb.GetLabel() {
			switch lp.GetName() {
			case "workload_mixing_namespace":
				gotNS = lp.GetValue()
			case "workload_mixing":
				gotWM = lp.GetValue()
			}
		}
		if gotNS == namespace && gotWM == name {
			return pb.GetGauge().GetValue(), true
		}
	}
	return 0, false
}

func expectWorkloadMixingAvailableGauge(namespace, name string, expected float64) {
	val, exists := lookupWorkloadMixingAvailableGauge(namespace, name)
	ExpectWithOffset(1, exists).To(BeTrue(), "expected k8s_bridge_workload_mixing_available series for %s/%s to exist", namespace, name)
	ExpectWithOffset(1, val).To(Equal(expected))
}

func expectNoWorkloadMixingAvailableGauge(namespace, name string) {
	_, exists := lookupWorkloadMixingAvailableGauge(namespace, name)
	ExpectWithOffset(1, exists).To(BeFalse(), "expected k8s_bridge_workload_mixing_available series for %s/%s not to exist", namespace, name)
}

var _ = Describe("WorkloadMixing Controller", func() {
	const (
		resourceName         = "test-resource"
		resourceNamespace    = "default"
		testSlurmClusterName = "test-slurm-cluster"
		controllerNoRestapi  = "controller-no-restapi"
		wmTestName           = "wm-test"
		controllerTestName   = "controller-test"
		keySlurm             = "slurm.key"
		keyJWT               = "jwt.key"
	)

	ctx := context.Background()

	typeNamespacedName := types.NamespacedName{
		Name:      resourceName,
		Namespace: resourceNamespace,
	}

	Context("When setting up the controller with manager", func() {
		It("should register the reconciler successfully with default WatchableRules", func() {
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme: k8sClient.Scheme(),
			})
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := &WorkloadMixingReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}
			Expect(controllerReconciler.SetupWithManager(mgr)).To(Succeed())
		})

		It("should register the reconciler successfully when Rules include non-watchable rules", func() {
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme:     k8sClient.Scheme(),
				Controller: ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
			})
			Expect(err).NotTo(HaveOccurred())

			controllerReconciler := &WorkloadMixingReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
				Rules:  []rules.ValidationRule{staticRule{}},
			}
			Expect(controllerReconciler.SetupWithManager(mgr)).To(Succeed())
		})
	})

	Context("When reconciling WorkloadMixing resources", func() {
		createCR := func(ctx context.Context) {
			controllerCR := &slinkyv1beta1.Controller{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testSlurmClusterName,
					Namespace: resourceNamespace,
				},
				Spec: slinkyv1beta1.ControllerSpec{
					SlurmKeyRef: corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: testSlurmClusterName,
						},
						Key: keySlurm,
					},
					JwtKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: testSlurmClusterName,
						},
						Key: keyJWT,
					},
				},
			}
			Expect(k8sClient.Create(ctx, controllerCR)).To(Succeed())

			restapiCR := &slinkyv1beta1.RestApi{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testSlurmClusterName + "-restapi",
					Namespace: resourceNamespace,
				},
				Spec: slinkyv1beta1.RestApiSpec{
					ControllerRef: corev1.LocalObjectReference{
						Name: testSlurmClusterName,
					},
				},
			}
			Expect(k8sClient.Create(ctx, restapiCR)).To(Succeed())

			workloadmixing := &k8sbridgev1alpha1.WorkloadMixing{}
			err := k8sClient.Get(ctx, typeNamespacedName, workloadmixing)
			if err != nil && errors.IsNotFound(err) {
				resource := &k8sbridgev1alpha1.WorkloadMixing{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
						ControllerRef: corev1.LocalObjectReference{
							Name: testSlurmClusterName,
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		}

		deleteCR := func(ctx context.Context) {
			resource := &k8sbridgev1alpha1.WorkloadMixing{}
			if err := k8sClient.Get(ctx, typeNamespacedName, resource); err == nil {
				_ = k8sClient.Delete(ctx, resource)
			}

			controllerCR := &slinkyv1beta1.Controller{}
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: resourceNamespace, Name: testSlurmClusterName}, controllerCR); err == nil {
				_ = k8sClient.Delete(ctx, controllerCR)
			}

			restapiCR := &slinkyv1beta1.RestApi{}
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: resourceNamespace, Name: testSlurmClusterName + "-restapi"}, restapiCR); err == nil {
				_ = k8sClient.Delete(ctx, restapiCR)
			}
		}

		type testCase struct {
			setup          func(ctx context.Context)
			teardown       func(ctx context.Context)
			getClient      func() client.Client
			getRecorder    func() record.EventRecorder
			rules          []rules.ValidationRule
			req            reconcile.Request
			expectErr      bool
			expectedResult reconcile.Result
			validate       func(ctx context.Context, rec record.EventRecorder)
		}

		var savedCondition metav1.Condition

		DescribeTable("Reconcile scenarios",
			func(tc testCase) {
				metrics.DeleteWorkloadMixingMetrics(resourceNamespace, resourceName)
				defer metrics.DeleteWorkloadMixingMetrics(resourceNamespace, resourceName)

				if tc.setup != nil {
					tc.setup(ctx)
				}
				if tc.teardown != nil {
					defer tc.teardown(ctx)
				}

				var rec record.EventRecorder
				if tc.getRecorder != nil {
					rec = tc.getRecorder()
				}

				c := k8sClient
				if tc.getClient != nil {
					c = tc.getClient()
				}

				reconciler := &WorkloadMixingReconciler{
					Client:   c,
					Scheme:   k8sClient.Scheme(),
					Recorder: rec,
					Rules:    tc.rules,
				}

				res, err := reconciler.Reconcile(ctx, tc.req)
				if tc.expectErr {
					Expect(err).To(HaveOccurred())
				} else {
					Expect(err).NotTo(HaveOccurred())
				}
				Expect(res).To(Equal(tc.expectedResult))

				if tc.validate != nil {
					tc.validate(ctx, rec)
				}
			},
			Entry("initial reconciliation setting status to Available and recording event", testCase{
				setup:    createCR,
				teardown: deleteCR,
				getRecorder: func() record.EventRecorder {
					return record.NewFakeRecorder(10)
				},
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      false,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Status.Conditions).NotTo(BeEmpty())
					Expect(reconciled.Status.Conditions[0].Type).To(Equal("Available"))
					Expect(reconciled.Status.Conditions[0].Status).To(Equal(metav1.ConditionTrue))
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 1.0)

					fakeRec := rec.(*record.FakeRecorder)
					Eventually(fakeRec.Events).Should(Receive(ContainSubstring("WorkloadMixing successfully reconciled")))
				},
			}),
			Entry("podTemplate problems send Warning Events once for each spec generation", testCase{
				setup: func(ctx context.Context) {
					createCR(ctx)
					wm := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, wm)).To(Succeed())
					wm.Spec.PodTemplate = &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
						{
							Name:  slurmjob.ContainerSlurmd,
							Image: "slurmd",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
								Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
							},
						},
						{Name: "sidecar", Image: "sidecar"},
					}}}
					Expect(k8sClient.Update(ctx, wm)).To(Succeed())
				},
				teardown:       deleteCR,
				getRecorder:    func() record.EventRecorder { return record.NewFakeRecorder(10) },
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					fakeRec := rec.(*record.FakeRecorder)
					Expect(fakeRec.Events).To(Receive(ContainSubstring("WorkloadMixing successfully reconciled")))
					Expect(fakeRec.Events).To(Receive(Equal("Warning MaxNodeSizeNotConfigured Maximum node size not configured: " +
						"the slurmd container in spec.podTemplate has no limit for memory")))
					Expect(fakeRec.Events).To(Receive(ContainSubstring("SlurmdRequestsIgnored")))
					Expect(fakeRec.Events).To(Receive(Equal("Warning ContainersWithoutLimits Containers in spec.podTemplate have no cpu or memory limit: " +
						"sidecar. Without pod-level resources, the pods have no cgroup limit")))

					r := &WorkloadMixingReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Recorder: rec}
					_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
					Expect(err).NotTo(HaveOccurred())
					Expect(fakeRec.Events).NotTo(Receive())
				},
			}),
			Entry("idempotent reconciliation when conditions are already set", testCase{
				setup: func(ctx context.Context) {
					createCR(ctx)
					r := &WorkloadMixingReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
					_, _ = r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
				},
				teardown:       deleteCR,
				getRecorder:    func() record.EventRecorder { return record.NewFakeRecorder(10) },
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      false,
				expectedResult: reconcile.Result{},
			}),
			Entry("resource not found (NotFound)", testCase{
				getRecorder:    func() record.EventRecorder { return record.NewFakeRecorder(10) },
				req:            reconcile.Request{NamespacedName: types.NamespacedName{Name: "non-existent-resource", Namespace: resourceNamespace}},
				expectErr:      false,
				expectedResult: reconcile.Result{},
			}),
			Entry("reconciliation without event recorder (nil recorder)", testCase{
				setup:          createCR,
				teardown:       deleteCR,
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      false,
				expectedResult: reconcile.Result{},
			}),
			Entry("Get client call fails unexpectedly", testCase{
				getClient: func() client.Client {
					return fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithInterceptorFuncs(interceptor.Funcs{
						Get: func(ctx context.Context, client client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
							return errors.NewInternalError(fmt.Errorf("fake internal error"))
						},
					}).Build()
				},
				getRecorder:    func() record.EventRecorder { return record.NewFakeRecorder(10) },
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      true,
				expectedResult: reconcile.Result{},
			}),
			Entry("Status update fails and emits warning event", testCase{
				getClient: func() client.Client {
					return fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(&k8sbridgev1alpha1.WorkloadMixing{
						ObjectMeta: metav1.ObjectMeta{
							Name:      resourceName,
							Namespace: resourceNamespace,
						},
						Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
							ControllerRef: corev1.LocalObjectReference{
								Name: testSlurmClusterName,
							},
						},
					}).WithInterceptorFuncs(interceptor.Funcs{
						SubResourceUpdate: func(ctx context.Context, client client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
							if subResourceName == "status" {
								return errors.NewInternalError(fmt.Errorf("fake status update error"))
							}
							return client.SubResource(subResourceName).Update(ctx, obj, opts...)
						},
					}).Build()
				},
				rules:          []rules.ValidationRule{staticRule{}},
				getRecorder:    func() record.EventRecorder { return record.NewFakeRecorder(10) },
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      true,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 0.0)
					fakeRec := rec.(*record.FakeRecorder)
					Eventually(fakeRec.Events).Should(Receive(ContainSubstring("Failed to update WorkloadMixing status")))
				},
			}),
			Entry("reconciliation when referenced Controller is missing sets Available to False with Reason ControllerNotFound", testCase{
				setup: func(ctx context.Context) {
					resource := &k8sbridgev1alpha1.WorkloadMixing{
						ObjectMeta: metav1.ObjectMeta{
							Name:      resourceName,
							Namespace: resourceNamespace,
						},
						Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
							ControllerRef: corev1.LocalObjectReference{
								Name: "missing-controller",
							},
						},
					}
					Expect(k8sClient.Create(ctx, resource)).To(Succeed())
				},
				teardown: func(ctx context.Context) {
					resource := &k8sbridgev1alpha1.WorkloadMixing{}
					if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: resourceNamespace, Name: resourceName}, resource); err == nil {
						_ = k8sClient.Delete(ctx, resource)
					}
				},
				getRecorder:    func() record.EventRecorder { return record.NewFakeRecorder(10) },
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      false,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Status.Conditions).NotTo(BeEmpty())
					Expect(reconciled.Status.Conditions[0].Type).To(Equal(k8sbridgev1alpha1.ConditionTypeAvailable))
					Expect(reconciled.Status.Conditions[0].Status).To(Equal(metav1.ConditionFalse))
					Expect(reconciled.Status.Conditions[0].Reason).To(Equal(rules.ReasonSlurmControllerNotFound))
					Expect(reconciled.Status.Conditions[0].Message).To(Equal(
						`Referenced Controller "missing-controller" not found; No RestApi found for Controller "missing-controller"`,
					))
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 0.0)
				},
			}),
			Entry("reconciliation when referenced Controller exists but RestApi is missing sets Available to False with Reason RestApiNotFound", testCase{
				setup: func(ctx context.Context) {
					controllerCR := &slinkyv1beta1.Controller{
						ObjectMeta: metav1.ObjectMeta{
							Name:      controllerNoRestapi,
							Namespace: resourceNamespace,
						},
						Spec: slinkyv1beta1.ControllerSpec{
							SlurmKeyRef: corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: "test-secret",
								},
								Key: keySlurm,
							},
							JwtKeyRef: &corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: "test-secret",
								},
								Key: keyJWT,
							},
						},
					}
					Expect(k8sClient.Create(ctx, controllerCR)).To(Succeed())

					resource := &k8sbridgev1alpha1.WorkloadMixing{
						ObjectMeta: metav1.ObjectMeta{
							Name:      resourceName,
							Namespace: resourceNamespace,
						},
						Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
							ControllerRef: corev1.LocalObjectReference{
								Name: controllerNoRestapi,
							},
						},
					}
					Expect(k8sClient.Create(ctx, resource)).To(Succeed())
				},
				teardown: func(ctx context.Context) {
					resource := &k8sbridgev1alpha1.WorkloadMixing{}
					if err := k8sClient.Get(ctx, typeNamespacedName, resource); err == nil {
						_ = k8sClient.Delete(ctx, resource)
					}
					controllerCR := &slinkyv1beta1.Controller{}
					if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: resourceNamespace, Name: controllerNoRestapi}, controllerCR); err == nil {
						_ = k8sClient.Delete(ctx, controllerCR)
					}
				},
				getRecorder:    func() record.EventRecorder { return record.NewFakeRecorder(10) },
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      false,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Status.Conditions).NotTo(BeEmpty())
					Expect(reconciled.Status.Conditions[0].Type).To(Equal(k8sbridgev1alpha1.ConditionTypeAvailable))
					Expect(reconciled.Status.Conditions[0].Status).To(Equal(metav1.ConditionFalse))
					Expect(reconciled.Status.Conditions[0].Reason).To(Equal(rules.ReasonSlurmRestAPINotFound))
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 0.0)
				},
			}),
			Entry("reconciliation aggregates multiple rule failures using first failed rule Reason", testCase{
				setup:       createCR,
				teardown:    deleteCR,
				getRecorder: func() record.EventRecorder { return record.NewFakeRecorder(10) },
				rules: []rules.ValidationRule{
					staticRule{},
					staticRule{failure: &rules.ValidationFailure{Reason: "FirstRuleFailed", Message: "first failure"}},
					staticRule{failure: &rules.ValidationFailure{Reason: "SecondRuleFailed", Message: "second failure"}},
				},
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      false,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Status.Conditions).NotTo(BeEmpty())
					Expect(reconciled.Status.Conditions[0].Type).To(Equal(k8sbridgev1alpha1.ConditionTypeAvailable))
					Expect(reconciled.Status.Conditions[0].Status).To(Equal(metav1.ConditionFalse))
					Expect(reconciled.Status.Conditions[0].Reason).To(Equal("FirstRuleFailed"))
					Expect(reconciled.Status.Conditions[0].Message).To(Equal("first failure; second failure"))
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 0.0)
				},
			}),
			Entry("reconciliation truncates aggregated rule messages exceeding maxConditionMessageLength on a valid UTF-8 boundary", testCase{
				setup:       createCR,
				teardown:    deleteCR,
				getRecorder: func() record.EventRecorder { return record.NewFakeRecorder(10) },
				rules: []rules.ValidationRule{
					staticRule{failure: &rules.ValidationFailure{
						Reason:  "FirstRuleFailed",
						Message: strings.Repeat("a", maxConditionMessageLength-10),
					}},
					staticRule{failure: &rules.ValidationFailure{
						Reason:  "SecondRuleFailed",
						Message: strings.Repeat("ż", 50),
					}},
				},
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      false,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Status.Conditions).To(HaveLen(1))
					msg := reconciled.Status.Conditions[0].Message
					Expect(reconciled.Status.Conditions[0].Status).To(Equal(metav1.ConditionFalse))
					Expect(reconciled.Status.Conditions[0].Reason).To(Equal("FirstRuleFailed"))
					// Byte 32765 (maxConditionMessageLength - len("...")) lands on the second byte of the 3rd "ż",
					// so truncation backs up 1 byte to keep the first two "ż" runes intact (32767 bytes total).
					Expect(msg).To(HaveLen(maxConditionMessageLength - 1))
					Expect(msg).To(HaveSuffix("; żż" + truncatedMessageSuffix))
					Expect(utf8.ValidString(msg)).To(BeTrue())
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 0.0)
				},
			}),
			Entry("reconciliation returns error without mutating existing Available=True status when a ValidationRule returns a runtime error", testCase{
				setup: func(ctx context.Context) {
					createCR(ctx)
					r := &WorkloadMixingReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
					_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
					Expect(err).NotTo(HaveOccurred())

					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Status.Conditions).To(HaveLen(1))
					savedCondition = reconciled.Status.Conditions[0]
					Expect(savedCondition.Status).To(Equal(metav1.ConditionTrue))
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 1.0)
				},
				teardown:    deleteCR,
				getRecorder: func() record.EventRecorder { return record.NewFakeRecorder(10) },
				rules: []rules.ValidationRule{
					staticRule{err: fmt.Errorf("transient rule error")},
				},
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      true,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Status.Conditions).To(HaveLen(1))
					Expect(reconciled.Status.Conditions[0]).To(Equal(savedCondition))
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 1.0)

					fakeRec := rec.(*record.FakeRecorder)
					Expect(fakeRec.Events).To(BeEmpty())
				},
			}),
			Entry("reconciliation sets availability gauge to 0 without writing status when initial evaluation returns a runtime error", testCase{
				setup:       createCR,
				teardown:    deleteCR,
				getRecorder: func() record.EventRecorder { return record.NewFakeRecorder(10) },
				rules: []rules.ValidationRule{
					staticRule{err: fmt.Errorf("transient rule error")},
				},
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      true,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Status.Conditions).To(BeEmpty())
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 0.0)

					fakeRec := rec.(*record.FakeRecorder)
					Expect(fakeRec.Events).To(BeEmpty())
				},
			}),
			Entry("reconciliation flips availability gauge to 0 without mutating status when a spec edit hits a runtime rule error", testCase{
				setup: func(ctx context.Context) {
					createCR(ctx)
					r := &WorkloadMixingReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
					_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
					Expect(err).NotTo(HaveOccurred())
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 1.0)

					current := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, current)).To(Succeed())
					savedCondition = current.Status.Conditions[0]

					current.Spec.PartitionsMapping = []k8sbridgev1alpha1.PartitionMapping{
						{Partition: "edited-partition", LocalQueue: "q1"},
					}
					Expect(k8sClient.Update(ctx, current)).To(Succeed())
				},
				teardown:    deleteCR,
				getRecorder: func() record.EventRecorder { return record.NewFakeRecorder(10) },
				rules: []rules.ValidationRule{
					staticRule{err: fmt.Errorf("transient rule error")},
				},
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      true,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Generation).To(BeNumerically(">", savedCondition.ObservedGeneration))
					Expect(reconciled.Status.Conditions).To(HaveLen(1))
					Expect(reconciled.Status.Conditions[0]).To(Equal(savedCondition))
					Expect(reconciled.IsAvailable()).To(BeFalse())
					expectWorkloadMixingAvailableGauge(resourceNamespace, resourceName, 0.0)

					fakeRec := rec.(*record.FakeRecorder)
					Expect(fakeRec.Events).To(BeEmpty())
				},
			}),
			Entry("reconciliation with single, multiple distinct, and omitted workloadPriorityClass partition mappings setting status to Available", testCase{
				setup: func(ctx context.Context) {
					controllerCR := &slinkyv1beta1.Controller{
						ObjectMeta: metav1.ObjectMeta{
							Name:      testSlurmClusterName,
							Namespace: resourceNamespace,
						},
						Spec: slinkyv1beta1.ControllerSpec{
							SlurmKeyRef: corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: testSlurmClusterName,
								},
								Key: keySlurm,
							},
							JwtKeyRef: &corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: testSlurmClusterName,
								},
								Key: keyJWT,
							},
						},
					}
					Expect(k8sClient.Create(ctx, controllerCR)).To(Succeed())

					restapiCR := &slinkyv1beta1.RestApi{
						ObjectMeta: metav1.ObjectMeta{
							Name:      testSlurmClusterName + "-restapi",
							Namespace: resourceNamespace,
						},
						Spec: slinkyv1beta1.RestApiSpec{
							ControllerRef: corev1.LocalObjectReference{
								Name: testSlurmClusterName,
							},
						},
					}
					Expect(k8sClient.Create(ctx, restapiCR)).To(Succeed())
					Expect(k8sClient.Create(ctx, newUnstructuredLocalQueue(resourceNamespace, resourceNamespace))).To(Succeed())
					Expect(k8sClient.Create(ctx, newUnstructuredWorkloadPriorityClass("prod-high", 100))).To(Succeed())
					Expect(k8sClient.Create(ctx, newUnstructuredWorkloadPriorityClass("batch-low", 10))).To(Succeed())

					resource := &k8sbridgev1alpha1.WorkloadMixing{
						ObjectMeta: metav1.ObjectMeta{
							Name:      resourceName,
							Namespace: resourceNamespace,
						},
						Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
							ControllerRef: corev1.LocalObjectReference{
								Name: testSlurmClusterName,
							},
							PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
								{
									Partition:             "high-prio",
									LocalQueue:            resourceNamespace,
									WorkloadPriorityClass: "prod-high",
								},
								{
									Partition:             "low-prio",
									LocalQueue:            resourceNamespace,
									WorkloadPriorityClass: "batch-low",
								},
								{
									Partition:  "default-prio",
									LocalQueue: resourceNamespace,
								},
							},
						},
					}
					Expect(k8sClient.Create(ctx, resource)).To(Succeed())
				},
				teardown: func(ctx context.Context) {
					deleteCR(ctx)
					_ = client.IgnoreNotFound(k8sClient.Delete(ctx, newUnstructuredLocalQueue(resourceNamespace, resourceNamespace)))
					_ = client.IgnoreNotFound(k8sClient.Delete(ctx, newUnstructuredWorkloadPriorityClass("prod-high", 100)))
					_ = client.IgnoreNotFound(k8sClient.Delete(ctx, newUnstructuredWorkloadPriorityClass("batch-low", 10)))
				},
				getRecorder: func() record.EventRecorder {
					return record.NewFakeRecorder(10)
				},
				req:            reconcile.Request{NamespacedName: typeNamespacedName},
				expectErr:      false,
				expectedResult: reconcile.Result{},
				validate: func(ctx context.Context, rec record.EventRecorder) {
					reconciled := &k8sbridgev1alpha1.WorkloadMixing{}
					Expect(k8sClient.Get(ctx, typeNamespacedName, reconciled)).To(Succeed())
					Expect(reconciled.Status.Conditions).NotTo(BeEmpty())
					Expect(reconciled.Status.Conditions[0].Type).To(Equal(k8sbridgev1alpha1.ConditionTypeAvailable))
					Expect(reconciled.Status.Conditions[0].Status).To(Equal(metav1.ConditionTrue))
					Expect(reconciled.Spec.PartitionsMapping).To(HaveLen(3))
					Expect(reconciled.Spec.PartitionsMapping[0].WorkloadPriorityClass).To(Equal("prod-high"))
					Expect(reconciled.Spec.PartitionsMapping[1].WorkloadPriorityClass).To(Equal("batch-low"))
					Expect(reconciled.Spec.PartitionsMapping[2].WorkloadPriorityClass).To(BeEmpty())
				},
			}),
		)
	})

	Context("When mapping secondary resource events", func() {
		It("should map Controller events to matching WorkloadMixing reconcile requests via SlurmControllerRule", func() {
			wm := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmTestName,
					Namespace: resourceNamespace,
				},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{
						Name: controllerTestName,
					},
				},
			}
			wmOther := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmTestName,
					Namespace: "secondary-ns",
				},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{
						Name: controllerTestName,
					},
				},
			}
			fakeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(wm, wmOther).Build()
			r := &WorkloadMixingReconciler{Client: fakeClient, Scheme: k8sClient.Scheme()}

			ctrlObj := &slinkyv1beta1.Controller{
				ObjectMeta: metav1.ObjectMeta{
					Name:      controllerTestName,
					Namespace: resourceNamespace,
				},
			}
			mapper := r.enqueueMatchingWMs(rules.SlurmControllerRule{}.Watch().Matches)
			reqs := mapper(ctx, ctrlObj)
			Expect(reqs).To(HaveLen(1))
			Expect(reqs[0].NamespacedName).To(Equal(types.NamespacedName{Namespace: resourceNamespace, Name: wmTestName}))
		})

		It("should map RestApi events to matching WorkloadMixing reconcile requests via SlurmRestAPIRule", func() {
			wm := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmTestName,
					Namespace: resourceNamespace,
				},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{
						Name: controllerTestName,
					},
				},
			}
			fakeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(wm).Build()
			r := &WorkloadMixingReconciler{Client: fakeClient, Scheme: k8sClient.Scheme()}

			restAPIObj := &slinkyv1beta1.RestApi{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "restapi-test",
					Namespace: resourceNamespace,
				},
				Spec: slinkyv1beta1.RestApiSpec{
					ControllerRef: corev1.LocalObjectReference{
						Name: controllerTestName,
					},
				},
			}
			mapper := r.enqueueMatchingWMs(rules.SlurmRestAPIRule{}.Watch().Matches)
			reqs := mapper(ctx, restAPIObj)
			Expect(reqs).To(HaveLen(1))
			Expect(reqs[0].NamespacedName).To(Equal(types.NamespacedName{Namespace: resourceNamespace, Name: wmTestName}))
		})

		It("should map LocalQueue metadata events to matching WorkloadMixing reconcile requests via LocalQueueRule", func() {
			wmMatching := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmTestName,
					Namespace: resourceNamespace,
				},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: "p1", LocalQueue: "q1"},
					},
				},
			}
			wmOtherQueue := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "wm-other-queue",
					Namespace: resourceNamespace,
				},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: "p2", LocalQueue: "q2"},
					},
				},
			}
			wmOtherNS := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmTestName,
					Namespace: "secondary-ns",
				},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: "p1", LocalQueue: "q1"},
					},
				},
			}
			fakeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(wmMatching, wmOtherQueue, wmOtherNS).Build()
			r := &WorkloadMixingReconciler{Client: fakeClient, Scheme: k8sClient.Scheme()}

			lqMeta := refresolver.NewLocalQueueMeta()
			lqMeta.Namespace = resourceNamespace
			lqMeta.Name = "q1"

			mapper := r.enqueueMatchingWMs(rules.LocalQueueRule{}.Watch().Matches)
			reqs := mapper(ctx, lqMeta)
			Expect(reqs).To(HaveLen(1))
			Expect(reqs[0].NamespacedName).To(Equal(types.NamespacedName{Namespace: resourceNamespace, Name: wmTestName}))
		})

		It("should list across all namespaces when mapping cluster-scoped events and handle nil or List errors safely", func() {
			wm1 := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmTestName,
					Namespace: resourceNamespace,
				},
			}
			wm2 := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmTestName,
					Namespace: "cluster-test-ns",
				},
			}
			fakeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(wm1, wm2).Build()
			r := &WorkloadMixingReconciler{Client: fakeClient, Scheme: k8sClient.Scheme()}

			clusterScopedEvent := &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{Name: "cluster-scoped-trigger"},
			}
			mapper := r.enqueueMatchingWMs(func(_ client.Object, _ *k8sbridgev1alpha1.WorkloadMixing) bool {
				return true
			})
			reqs := mapper(ctx, clusterScopedEvent)
			Expect(reqs).To(ConsistOf(
				reconcile.Request{NamespacedName: types.NamespacedName{Namespace: resourceNamespace, Name: wmTestName}},
				reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "cluster-test-ns", Name: wmTestName}},
			))

			Expect(mapper(ctx, nil)).To(BeNil())
			Expect(r.enqueueMatchingWMs(nil)(ctx, clusterScopedEvent)).To(BeNil())

			errClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithInterceptorFuncs(interceptor.Funcs{
				List: func(_ context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
					return fmt.Errorf("list failure")
				},
			}).Build()
			rErr := &WorkloadMixingReconciler{Client: errClient, Scheme: k8sClient.Scheme()}
			Expect(rErr.enqueueMatchingWMs(func(_ client.Object, _ *k8sbridgev1alpha1.WorkloadMixing) bool {
				return true
			})(ctx, clusterScopedEvent)).To(BeNil())
		})
	})

	Context("When tracking inventory metrics", func() {
		const (
			wmMetrics1     = "wm-metrics-1"
			wmMetrics2     = "wm-metrics-2"
			otherNamespace = "other-ns"
		)

		It("should update active workload mixings, availability, and tracked partitions gauges", func() {
			wm1 := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmMetrics1,
					Namespace: resourceNamespace,
				},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{
						Name: testSlurmClusterName,
					},
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: "p1", LocalQueue: "q1"},
						{Partition: "p2", LocalQueue: "q2"},
					},
				},
			}
			wm1OtherNs := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmMetrics1,
					Namespace: otherNamespace,
				},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{
						Name: testSlurmClusterName,
					},
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: "p1", LocalQueue: "q1"},
					},
				},
			}
			otherNsCtrl := &slinkyv1beta1.Controller{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testSlurmClusterName,
					Namespace: otherNamespace,
				},
			}
			otherNsRestAPI := &slinkyv1beta1.RestApi{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testSlurmClusterName + "-restapi",
					Namespace: otherNamespace,
				},
				Spec: slinkyv1beta1.RestApiSpec{
					ControllerRef: corev1.LocalObjectReference{
						Name: testSlurmClusterName,
					},
				},
			}
			wm2 := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{
					Name:      wmMetrics2,
					Namespace: resourceNamespace,
				},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{
						Name: testSlurmClusterName,
					},
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: "p3", LocalQueue: "q3"},
					},
				},
			}

			js1 := &jobsetv1alpha2.JobSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "slurm-job-1",
					Namespace: resourceNamespace,
					OwnerReferences: []metav1.OwnerReference{
						{
							Kind: slurmjob.KindWorkloadMixing,
							Name: wmMetrics1,
						},
					},
					Labels: map[string]string{
						slurmjob.LabelSlurmJobID:     "1",
						slurmjob.LabelSlurmPartition: "p1",
					},
				},
			}

			fakeScheme := runtime.NewScheme()
			Expect(k8sbridgev1alpha1.AddToScheme(fakeScheme)).To(Succeed())
			Expect(slinkyv1beta1.AddToScheme(fakeScheme)).To(Succeed())
			Expect(jobsetv1alpha2.AddToScheme(fakeScheme)).To(Succeed())
			Expect(metav1.AddMetaToScheme(fakeScheme)).To(Succeed())

			otherNsLQ := refresolver.NewLocalQueueMeta()
			otherNsLQ.Namespace = otherNamespace
			otherNsLQ.Name = "q1"

			fakeClient := fake.NewClientBuilder().
				WithScheme(fakeScheme).
				WithStatusSubresource(&k8sbridgev1alpha1.WorkloadMixing{}).
				WithObjects(wm1, wm1OtherNs, otherNsCtrl, otherNsRestAPI, otherNsLQ, wm2, js1).
				Build()
			r := &WorkloadMixingReconciler{Client: fakeClient, Scheme: fakeScheme}

			metrics.DeleteWorkloadMixingMetrics(resourceNamespace, wmMetrics1)
			metrics.DeleteWorkloadMixingMetrics(otherNamespace, wmMetrics1)
			metrics.DeleteWorkloadMixingMetrics(resourceNamespace, wmMetrics2)

			// Reconcile wm1 (Controller missing in default -> Available=False -> 0.0)
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: resourceNamespace, Name: wmMetrics1}})
			Expect(err).NotTo(HaveOccurred())

			expectWorkloadMixingAvailableGauge(resourceNamespace, wmMetrics1, 0.0)
			Expect(testutil.ToFloat64(metrics.TrackedPartitions.WithLabelValues(resourceNamespace, wmMetrics1))).To(Equal(2.0))
			Expect(testutil.ToFloat64(metrics.ActiveWorkloadMixings)).To(Equal(3.0))
			Expect(testutil.ToFloat64(metrics.ActiveJobs.WithLabelValues(resourceNamespace, wmMetrics1, "p1"))).To(Equal(1.0))
			Expect(testutil.ToFloat64(metrics.ActiveJobs.WithLabelValues(resourceNamespace, wmMetrics1, "p2"))).To(Equal(0.0))

			// Reconcile same-named wm1 in otherNamespace (Controller + RestApi present -> Available=True -> 1.0)
			_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: otherNamespace, Name: wmMetrics1}})
			Expect(err).NotTo(HaveOccurred())
			expectWorkloadMixingAvailableGauge(otherNamespace, wmMetrics1, 1.0)
			Expect(testutil.ToFloat64(metrics.TrackedPartitions.WithLabelValues(otherNamespace, wmMetrics1))).To(Equal(1.0))

			// Reconcile wm2
			_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: resourceNamespace, Name: wmMetrics2}})
			Expect(err).NotTo(HaveOccurred())

			Expect(testutil.ToFloat64(metrics.TrackedPartitions.WithLabelValues(resourceNamespace, wmMetrics2))).To(Equal(1.0))
			Expect(testutil.ToFloat64(metrics.ActiveWorkloadMixings)).To(Equal(3.0))

			// Delete wm1 in resourceNamespace
			Expect(fakeClient.Delete(ctx, wm1)).To(Succeed())

			_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: resourceNamespace, Name: wmMetrics1}})
			Expect(err).NotTo(HaveOccurred())

			Expect(testutil.ToFloat64(metrics.ActiveWorkloadMixings)).To(Equal(2.0))
			expectNoWorkloadMixingAvailableGauge(resourceNamespace, wmMetrics1)
			expectWorkloadMixingAvailableGauge(otherNamespace, wmMetrics1, 1.0)
			Expect(metrics.TrackedPartitions.DeleteLabelValues(resourceNamespace, wmMetrics1)).To(BeFalse())
			Expect(testutil.ToFloat64(metrics.TrackedPartitions.WithLabelValues(otherNamespace, wmMetrics1))).To(Equal(1.0))
			Expect(testutil.ToFloat64(metrics.TrackedPartitions.WithLabelValues(resourceNamespace, wmMetrics2))).To(Equal(1.0))

			// Clean up remaining metric series
			metrics.DeleteWorkloadMixingMetrics(otherNamespace, wmMetrics1)
			metrics.DeleteWorkloadMixingMetrics(resourceNamespace, wmMetrics2)
		})
	})

	Context("When enforcing cross-WorkloadMixing partition uniqueness with a running manager", func() {
		It("detects conflicts and automatically promotes newer WorkloadMixings on spec update and deletion", func() {
			const (
				conflictNS   = "partition-conflict-test"
				partShared   = "shared"
				partExtra    = "extra"
				wmOlderName  = "wm-a"
				wmSecondName = "wm-b"
				wmThirdName  = "wm-c"
				timeout      = 10 * time.Second
				pollInterval = 50 * time.Millisecond
			)

			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: conflictNS}}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())

			controllerCR := &slinkyv1beta1.Controller{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testSlurmClusterName,
					Namespace: conflictNS,
				},
				Spec: slinkyv1beta1.ControllerSpec{
					SlurmKeyRef: corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: testSlurmClusterName},
						Key:                  keySlurm,
					},
					JwtKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: testSlurmClusterName},
						Key:                  keyJWT,
					},
				},
			}
			restapiCR := &slinkyv1beta1.RestApi{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testSlurmClusterName + "-restapi",
					Namespace: conflictNS,
				},
				Spec: slinkyv1beta1.RestApiSpec{
					ControllerRef: corev1.LocalObjectReference{Name: testSlurmClusterName},
				},
			}
			conflictLQ := newUnstructuredLocalQueue(conflictNS, "q1")
			Expect(k8sClient.Create(ctx, controllerCR)).To(Succeed())
			Expect(k8sClient.Create(ctx, restapiCR)).To(Succeed())
			Expect(k8sClient.Create(ctx, conflictLQ)).To(Succeed())

			DeferCleanup(func() {
				for _, name := range []string{wmOlderName, wmSecondName, wmThirdName} {
					wm := &k8sbridgev1alpha1.WorkloadMixing{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: conflictNS}}
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, wm))).To(Succeed())
					metrics.DeleteWorkloadMixingMetrics(conflictNS, name)
				}
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, conflictLQ))).To(Succeed())
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, restapiCR))).To(Succeed())
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, controllerCR))).To(Succeed())
			})

			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme:                 k8sClient.Scheme(),
				Metrics:                metricsserver.Options{BindAddress: "0"},
				HealthProbeBindAddress: "0",
				Controller:             ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
			})
			Expect(err).NotTo(HaveOccurred())

			reconciler := &WorkloadMixingReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}
			Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

			mgrCtx, mgrCancel := context.WithCancel(ctx)
			mgrDone := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(mgrDone)
				Expect(mgr.Start(mgrCtx)).To(Succeed())
			}()
			DeferCleanup(func() {
				mgrCancel()
				Eventually(mgrDone, timeout).Should(BeClosed())
			})
			Expect(mgr.GetCache().WaitForCacheSync(mgrCtx)).To(BeTrue())

			expectAvailableCondition := func(name string, status metav1.ConditionStatus, reason, message string) {
				Eventually(func(g Gomega) {
					wm := &k8sbridgev1alpha1.WorkloadMixing{}
					g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: conflictNS, Name: name}, wm)).To(Succeed())
					cond := meta.FindStatusCondition(wm.Status.Conditions, k8sbridgev1alpha1.ConditionTypeAvailable)
					g.Expect(cond).NotTo(BeNil())
					g.Expect(cond.ObservedGeneration).To(Equal(wm.Generation))
					g.Expect(cond.Status).To(Equal(status))
					g.Expect(cond.Reason).To(Equal(reason))
					if message != "" {
						g.Expect(cond.Message).To(Equal(message))
					}
				}, timeout, pollInterval).Should(Succeed())
			}

			newWM := func(name string, partitions ...string) *k8sbridgev1alpha1.WorkloadMixing {
				mappings := make([]k8sbridgev1alpha1.PartitionMapping, 0, len(partitions))
				for _, p := range partitions {
					mappings = append(mappings, k8sbridgev1alpha1.PartitionMapping{Partition: p, LocalQueue: "q1"})
				}
				return &k8sbridgev1alpha1.WorkloadMixing{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: conflictNS},
					Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
						ControllerRef:     corev1.LocalObjectReference{Name: testSlurmClusterName},
						PartitionsMapping: mappings,
					},
				}
			}

			wmOlder := newWM(wmOlderName, partShared, partExtra)
			Expect(k8sClient.Create(ctx, wmOlder)).To(Succeed())
			Expect(k8sClient.Create(ctx, newWM(wmSecondName, partShared))).To(Succeed())

			expectAvailableCondition(wmOlderName, metav1.ConditionTrue, ReasonReconciled, "")
			expectAvailableCondition(wmSecondName, metav1.ConditionFalse, rules.ReasonPartitionConflict,
				`Partition "shared" is already claimed by WorkloadMixing "wm-a"`)

			// Dropping the overlapping partition from wm-a must automatically promote wm-b via the sibling watch.
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: conflictNS, Name: wmOlderName}, wmOlder)).To(Succeed())
			wmOlder.Spec.PartitionsMapping = []k8sbridgev1alpha1.PartitionMapping{{Partition: partExtra, LocalQueue: "q1"}}
			Expect(k8sClient.Update(ctx, wmOlder)).To(Succeed())
			expectAvailableCondition(wmSecondName, metav1.ConditionTrue, ReasonReconciled, "")

			// Creating wm-c on "extra" conflicts with wm-a; deleting wm-a must automatically promote wm-c.
			Expect(k8sClient.Create(ctx, newWM(wmThirdName, partExtra))).To(Succeed())
			expectAvailableCondition(wmThirdName, metav1.ConditionFalse, rules.ReasonPartitionConflict,
				`Partition "extra" is already claimed by WorkloadMixing "wm-a"`)

			Expect(k8sClient.Delete(ctx, wmOlder)).To(Succeed())
			expectAvailableCondition(wmThirdName, metav1.ConditionTrue, ReasonReconciled, "")
		})
	})

	Context("When validating referenced LocalQueue lifecycle with a running manager", func() {
		It("tracks LocalQueue creation, stopPolicy and status tolerance, terminating state, deletion, and recreation", func() {
			const (
				lifecycleNS   = "localqueue-lifecycle-test"
				wmName        = "wm-localqueue-lifecycle"
				missingQueue  = "missing-q"
				partGPU       = "gpu"
				holdFinalizer = "test.k8s-bridge.x-k8s.io/hold-delete"
				timeout       = 10 * time.Second
				pollInterval  = 50 * time.Millisecond
			)

			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: lifecycleNS}}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())

			controllerCR := &slinkyv1beta1.Controller{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testSlurmClusterName,
					Namespace: lifecycleNS,
				},
				Spec: slinkyv1beta1.ControllerSpec{
					SlurmKeyRef: corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: testSlurmClusterName},
						Key:                  keySlurm,
					},
					JwtKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: testSlurmClusterName},
						Key:                  keyJWT,
					},
				},
			}
			restapiCR := &slinkyv1beta1.RestApi{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testSlurmClusterName + "-restapi",
					Namespace: lifecycleNS,
				},
				Spec: slinkyv1beta1.RestApiSpec{
					ControllerRef: corev1.LocalObjectReference{Name: testSlurmClusterName},
				},
			}
			Expect(k8sClient.Create(ctx, controllerCR)).To(Succeed())
			Expect(k8sClient.Create(ctx, restapiCR)).To(Succeed())

			DeferCleanup(func() {
				lqCleanup := newUnstructuredLocalQueue(lifecycleNS, missingQueue)
				if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: lifecycleNS, Name: missingQueue}, lqCleanup); err == nil {
					if len(lqCleanup.GetFinalizers()) > 0 {
						lqCleanup.SetFinalizers(nil)
						Expect(k8sClient.Update(ctx, lqCleanup)).To(Succeed())
					}
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, lqCleanup))).To(Succeed())
				}
				wmCleanup := &k8sbridgev1alpha1.WorkloadMixing{ObjectMeta: metav1.ObjectMeta{Name: wmName, Namespace: lifecycleNS}}
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, wmCleanup))).To(Succeed())
				metrics.DeleteWorkloadMixingMetrics(lifecycleNS, wmName)
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, restapiCR))).To(Succeed())
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, controllerCR))).To(Succeed())
			})

			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme:                 k8sClient.Scheme(),
				Metrics:                metricsserver.Options{BindAddress: "0"},
				HealthProbeBindAddress: "0",
				Controller:             ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
			})
			Expect(err).NotTo(HaveOccurred())

			reconciler := &WorkloadMixingReconciler{
				Client: mgr.GetClient(),
				Scheme: mgr.GetScheme(),
			}
			Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

			mgrCtx, mgrCancel := context.WithCancel(ctx)
			mgrDone := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(mgrDone)
				Expect(mgr.Start(mgrCtx)).To(Succeed())
			}()
			DeferCleanup(func() {
				mgrCancel()
				Eventually(mgrDone, timeout).Should(BeClosed())
			})
			Expect(mgr.GetCache().WaitForCacheSync(mgrCtx)).To(BeTrue())

			assertWMState := func(g Gomega, status metav1.ConditionStatus, reason, msgSubstr string, expectedGauge float64) {
				wm := &k8sbridgev1alpha1.WorkloadMixing{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: lifecycleNS, Name: wmName}, wm)).To(Succeed())
				cond := meta.FindStatusCondition(wm.Status.Conditions, k8sbridgev1alpha1.ConditionTypeAvailable)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.ObservedGeneration).To(Equal(wm.Generation))
				g.Expect(cond.Status).To(Equal(status))
				g.Expect(cond.Reason).To(Equal(reason))
				if msgSubstr != "" {
					g.Expect(cond.Message).To(ContainSubstring(msgSubstr))
				}
				val, exists := lookupWorkloadMixingAvailableGauge(lifecycleNS, wmName)
				g.Expect(exists).To(BeTrue())
				g.Expect(val).To(Equal(expectedGauge))
			}

			// Step 1: WM created before LocalQueue exists -> Available=False (LocalQueueNotFound).
			wm := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{Name: wmName, Namespace: lifecycleNS},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{Name: testSlurmClusterName},
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: partGPU, LocalQueue: missingQueue},
					},
				},
			}
			Expect(k8sClient.Create(ctx, wm)).To(Succeed())
			Eventually(func(g Gomega) {
				assertWMState(g, metav1.ConditionFalse, rules.ReasonLocalQueueNotFound,
					`LocalQueue "missing-q" not found (partition: "gpu")`, 0.0)
			}, timeout, pollInterval).Should(Succeed())

			// Step 2: Create missing LocalQueue with a dummy finalizer -> metadata watch flips WM to Available=True.
			lq := newUnstructuredLocalQueue(lifecycleNS, missingQueue)
			lq.SetFinalizers([]string{holdFinalizer})
			Expect(k8sClient.Create(ctx, lq)).To(Succeed())
			Eventually(func(g Gomega) {
				assertWMState(g, metav1.ConditionTrue, ReasonReconciled, "", 1.0)
			}, timeout, pollInterval).Should(Succeed())

			// Step 3: Update spec.stopPolicy and status.conditions -> WM stays Available=True
			// even when Reconcile runs directly against the updated cached metadata.
			Expect(unstructured.SetNestedField(lq.Object, "Hold", "spec", "stopPolicy")).To(Succeed())
			Expect(k8sClient.Update(ctx, lq)).To(Succeed())
			Expect(unstructured.SetNestedSlice(lq.Object, []any{
				map[string]any{
					"type":   "Active",
					"status": "False",
					"reason": "Stopped",
				},
			}, "status", "conditions")).To(Succeed())
			Expect(k8sClient.Status().Update(ctx, lq)).To(Succeed())

			Eventually(func(g Gomega) {
				cachedLQ := refresolver.NewLocalQueueMeta()
				g.Expect(mgr.GetClient().Get(ctx, types.NamespacedName{Namespace: lifecycleNS, Name: missingQueue}, cachedLQ)).To(Succeed())
				g.Expect(cachedLQ.ResourceVersion).To(Equal(lq.GetResourceVersion()))
			}, timeout, pollInterval).Should(Succeed())
			_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: lifecycleNS, Name: wmName}})
			Expect(err).NotTo(HaveOccurred())
			assertWMState(Default, metav1.ConditionTrue, ReasonReconciled, "", 1.0)

			// Step 4: Delete LocalQueue while held by finalizer -> DeletionTimestamp transition flips WM to Available=False.
			Expect(k8sClient.Delete(ctx, lq)).To(Succeed())
			Eventually(func(g Gomega) {
				assertWMState(g, metav1.ConditionFalse, rules.ReasonLocalQueueNotFound, "is being deleted", 0.0)
			}, timeout, pollInterval).Should(Succeed())

			// Step 5: Remove finalizer -> DeleteEvent updates message to "not found"; recreating returns WM to Available=True.
			fetchedLQ := newUnstructuredLocalQueue(lifecycleNS, missingQueue)
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: lifecycleNS, Name: missingQueue}, fetchedLQ)).To(Succeed())
			fetchedLQ.SetFinalizers(nil)
			Expect(k8sClient.Update(ctx, fetchedLQ)).To(Succeed())

			Eventually(func(g Gomega) {
				assertWMState(g, metav1.ConditionFalse, rules.ReasonLocalQueueNotFound, "not found", 0.0)
			}, timeout, pollInterval).Should(Succeed())

			recreatedLQ := newUnstructuredLocalQueue(lifecycleNS, missingQueue)
			Expect(k8sClient.Create(ctx, recreatedLQ)).To(Succeed())
			Eventually(func(g Gomega) {
				assertWMState(g, metav1.ConditionTrue, ReasonReconciled, "", 1.0)
			}, timeout, pollInterval).Should(Succeed())

			// Step 6: Delete finalizer-free LocalQueue -> direct DeleteEvent flips WM to Available=False.
			Expect(k8sClient.Delete(ctx, recreatedLQ)).To(Succeed())
			Eventually(func(g Gomega) {
				assertWMState(g, metav1.ConditionFalse, rules.ReasonLocalQueueNotFound, "not found", 0.0)
			}, timeout, pollInterval).Should(Succeed())
		})
	})

	Context("When validating referenced WorkloadPriorityClass lifecycle with a running manager", func() {
		It("tracks cross-namespace creation, field updates, terminating state, deletion, and recreation", func() {
			const (
				ns1           = "wpc-lifecycle-ns-1"
				ns2           = "wpc-lifecycle-ns-2"
				wm1Name       = "wm-1"
				wm2Name       = "wm-2"
				wmOmittedName = "wm-omitted"
				missingPrio   = "missing-prio"
				partGPU       = "gpu"
				partCPU       = "cpu"
				queueName     = "q1"
				holdFinalizer = "test.k8s-bridge.x-k8s.io/hold-delete"
				timeout       = 10 * time.Second
				pollInterval  = 50 * time.Millisecond
			)

			namespaces := []string{ns1, ns2}
			controllers := make([]*slinkyv1beta1.Controller, 0, len(namespaces))
			restapis := make([]*slinkyv1beta1.RestApi, 0, len(namespaces))
			localQueues := make([]*unstructured.Unstructured, 0, len(namespaces))

			for _, nsName := range namespaces {
				ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}}
				Expect(k8sClient.Create(ctx, ns)).To(Succeed())

				controllerCR := &slinkyv1beta1.Controller{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSlurmClusterName,
						Namespace: nsName,
					},
					Spec: slinkyv1beta1.ControllerSpec{
						SlurmKeyRef: corev1.SecretKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: testSlurmClusterName},
							Key:                  keySlurm,
						},
						JwtKeyRef: &corev1.SecretKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: testSlurmClusterName},
							Key:                  keyJWT,
						},
					},
				}
				restapiCR := &slinkyv1beta1.RestApi{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testSlurmClusterName + "-restapi",
						Namespace: nsName,
					},
					Spec: slinkyv1beta1.RestApiSpec{
						ControllerRef: corev1.LocalObjectReference{Name: testSlurmClusterName},
					},
				}
				lqCR := newUnstructuredLocalQueue(nsName, queueName)

				Expect(k8sClient.Create(ctx, controllerCR)).To(Succeed())
				Expect(k8sClient.Create(ctx, restapiCR)).To(Succeed())
				Expect(k8sClient.Create(ctx, lqCR)).To(Succeed())

				controllers = append(controllers, controllerCR)
				restapis = append(restapis, restapiCR)
				localQueues = append(localQueues, lqCR)
			}

			DeferCleanup(func() {
				wpcCleanup := newUnstructuredWorkloadPriorityClass(missingPrio, 100)
				if err := k8sClient.Get(ctx, types.NamespacedName{Name: missingPrio}, wpcCleanup); err == nil {
					if len(wpcCleanup.GetFinalizers()) > 0 {
						wpcCleanup.SetFinalizers(nil)
						Expect(k8sClient.Update(ctx, wpcCleanup)).To(Succeed())
					}
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, wpcCleanup))).To(Succeed())
				}

				for _, wmKey := range []types.NamespacedName{
					{Namespace: ns1, Name: wm1Name},
					{Namespace: ns2, Name: wm2Name},
					{Namespace: ns1, Name: wmOmittedName},
				} {
					wmCleanup := &k8sbridgev1alpha1.WorkloadMixing{
						ObjectMeta: metav1.ObjectMeta{Name: wmKey.Name, Namespace: wmKey.Namespace},
					}
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, wmCleanup))).To(Succeed())
					metrics.DeleteWorkloadMixingMetrics(wmKey.Namespace, wmKey.Name)
				}

				for _, lqCR := range localQueues {
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, lqCR))).To(Succeed())
				}
				for _, restapiCR := range restapis {
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, restapiCR))).To(Succeed())
				}
				for _, controllerCR := range controllers {
					Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, controllerCR))).To(Succeed())
				}
			})

			mgr, err := ctrl.NewManager(cfg, ctrl.Options{
				Scheme:                 k8sClient.Scheme(),
				Metrics:                metricsserver.Options{BindAddress: "0"},
				HealthProbeBindAddress: "0",
				Controller:             ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
			})
			Expect(err).NotTo(HaveOccurred())

			reconciler := &WorkloadMixingReconciler{
				Client: mgr.GetClient(),
				Scheme: mgr.GetScheme(),
			}
			Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

			mgrCtx, mgrCancel := context.WithCancel(ctx)
			mgrDone := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(mgrDone)
				Expect(mgr.Start(mgrCtx)).To(Succeed())
			}()
			DeferCleanup(func() {
				mgrCancel()
				Eventually(mgrDone, timeout).Should(BeClosed())
			})
			Expect(mgr.GetCache().WaitForCacheSync(mgrCtx)).To(BeTrue())

			assertWMState := func(g Gomega, namespace, name string, status metav1.ConditionStatus, reason, msgSubstr string, expectedGauge float64) {
				wm := &k8sbridgev1alpha1.WorkloadMixing{}
				g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, wm)).To(Succeed())
				cond := meta.FindStatusCondition(wm.Status.Conditions, k8sbridgev1alpha1.ConditionTypeAvailable)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.ObservedGeneration).To(Equal(wm.Generation))
				g.Expect(cond.Status).To(Equal(status))
				g.Expect(cond.Reason).To(Equal(reason))
				if msgSubstr != "" {
					g.Expect(cond.Message).To(ContainSubstring(msgSubstr))
				}
				val, exists := lookupWorkloadMixingAvailableGauge(namespace, name)
				g.Expect(exists).To(BeTrue())
				g.Expect(val).To(Equal(expectedGauge))
			}

			// Step 1: Missing at WorkloadMixing create across two namespaces, while omitted class stays Available=True.
			wm1 := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{Name: wm1Name, Namespace: ns1},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{Name: testSlurmClusterName},
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: partGPU, LocalQueue: queueName, WorkloadPriorityClass: missingPrio},
					},
				},
			}
			wm2 := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{Name: wm2Name, Namespace: ns2},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{Name: testSlurmClusterName},
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: partGPU, LocalQueue: queueName, WorkloadPriorityClass: missingPrio},
					},
				},
			}
			wmOmitted := &k8sbridgev1alpha1.WorkloadMixing{
				ObjectMeta: metav1.ObjectMeta{Name: wmOmittedName, Namespace: ns1},
				Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
					ControllerRef: corev1.LocalObjectReference{Name: testSlurmClusterName},
					PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
						{Partition: partCPU, LocalQueue: queueName},
					},
				},
			}
			Expect(k8sClient.Create(ctx, wm1)).To(Succeed())
			Expect(k8sClient.Create(ctx, wm2)).To(Succeed())
			Expect(k8sClient.Create(ctx, wmOmitted)).To(Succeed())

			Eventually(func(g Gomega) {
				assertWMState(g, ns1, wm1Name, metav1.ConditionFalse, rules.ReasonWorkloadPriorityClassNotFound,
					`WorkloadPriorityClass "missing-prio" not found (partition: "gpu")`, 0.0)
				assertWMState(g, ns2, wm2Name, metav1.ConditionFalse, rules.ReasonWorkloadPriorityClassNotFound,
					`WorkloadPriorityClass "missing-prio" not found (partition: "gpu")`, 0.0)
				assertWMState(g, ns1, wmOmittedName, metav1.ConditionTrue, ReasonReconciled, "", 1.0)
			}, timeout, pollInterval).Should(Succeed())

			// Step 2: Create cluster-scoped WorkloadPriorityClass with a dummy finalizer -> fan-out flips both namespaces to Available=True.
			wpc := newUnstructuredWorkloadPriorityClass(missingPrio, 100)
			wpc.SetFinalizers([]string{holdFinalizer})
			Expect(k8sClient.Create(ctx, wpc)).To(Succeed())
			Eventually(func(g Gomega) {
				assertWMState(g, ns1, wm1Name, metav1.ConditionTrue, ReasonReconciled, "", 1.0)
				assertWMState(g, ns2, wm2Name, metav1.ConditionTrue, ReasonReconciled, "", 1.0)
			}, timeout, pollInterval).Should(Succeed())

			// Step 3: Update top-level fields -> both WMs stay Available=True even when Reconcile runs directly against updated cached metadata.
			wpc.Object["description"] = "updated"
			wpc.Object["value"] = int64(200)
			Expect(k8sClient.Update(ctx, wpc)).To(Succeed())

			Eventually(func(g Gomega) {
				cachedWPC := refresolver.NewWorkloadPriorityClassMeta()
				g.Expect(mgr.GetClient().Get(ctx, types.NamespacedName{Name: missingPrio}, cachedWPC)).To(Succeed())
				g.Expect(cachedWPC.ResourceVersion).To(Equal(wpc.GetResourceVersion()))
			}, timeout, pollInterval).Should(Succeed())

			_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns1, Name: wm1Name}})
			Expect(err).NotTo(HaveOccurred())
			_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns2, Name: wm2Name}})
			Expect(err).NotTo(HaveOccurred())
			assertWMState(Default, ns1, wm1Name, metav1.ConditionTrue, ReasonReconciled, "", 1.0)
			assertWMState(Default, ns2, wm2Name, metav1.ConditionTrue, ReasonReconciled, "", 1.0)

			// Step 4: Delete while held by finalizer -> DeletionTimestamp transition flips both WMs to Available=False ("is being deleted").
			Expect(k8sClient.Delete(ctx, wpc)).To(Succeed())
			Eventually(func(g Gomega) {
				assertWMState(g, ns1, wm1Name, metav1.ConditionFalse, rules.ReasonWorkloadPriorityClassNotFound, "is being deleted", 0.0)
				assertWMState(g, ns2, wm2Name, metav1.ConditionFalse, rules.ReasonWorkloadPriorityClassNotFound, "is being deleted", 0.0)
			}, timeout, pollInterval).Should(Succeed())
			assertWMState(Default, ns1, wmOmittedName, metav1.ConditionTrue, ReasonReconciled, "", 1.0)

			// Step 5: Remove finalizer -> DeleteEvent updates message to "not found"; recreating returns both WMs to Available=True.
			fetchedWPC := newUnstructuredWorkloadPriorityClass(missingPrio, 100)
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: missingPrio}, fetchedWPC)).To(Succeed())
			fetchedWPC.SetFinalizers(nil)
			Expect(k8sClient.Update(ctx, fetchedWPC)).To(Succeed())

			Eventually(func(g Gomega) {
				assertWMState(g, ns1, wm1Name, metav1.ConditionFalse, rules.ReasonWorkloadPriorityClassNotFound, "not found", 0.0)
				assertWMState(g, ns2, wm2Name, metav1.ConditionFalse, rules.ReasonWorkloadPriorityClassNotFound, "not found", 0.0)
			}, timeout, pollInterval).Should(Succeed())

			recreatedWPC := newUnstructuredWorkloadPriorityClass(missingPrio, 100)
			Expect(k8sClient.Create(ctx, recreatedWPC)).To(Succeed())
			Eventually(func(g Gomega) {
				assertWMState(g, ns1, wm1Name, metav1.ConditionTrue, ReasonReconciled, "", 1.0)
				assertWMState(g, ns2, wm2Name, metav1.ConditionTrue, ReasonReconciled, "", 1.0)
			}, timeout, pollInterval).Should(Succeed())

			// Step 6: Delete finalizer-free WorkloadPriorityClass -> direct DeleteEvent flips both WMs to Available=False.
			Expect(k8sClient.Delete(ctx, recreatedWPC)).To(Succeed())
			Eventually(func(g Gomega) {
				assertWMState(g, ns1, wm1Name, metav1.ConditionFalse, rules.ReasonWorkloadPriorityClassNotFound, "not found", 0.0)
				assertWMState(g, ns2, wm2Name, metav1.ConditionFalse, rules.ReasonWorkloadPriorityClassNotFound, "not found", 0.0)
			}, timeout, pollInterval).Should(Succeed())
			assertWMState(Default, ns1, wmOmittedName, metav1.ConditionTrue, ReasonReconciled, "", 1.0)
		})
	})
})
