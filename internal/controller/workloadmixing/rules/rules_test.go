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

package rules

import (
	"context"
	"errors"
	"testing"
	"time"

	slinkyv1beta1 "github.com/SlinkyProject/slurm-operator/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	k8sbridgev1alpha1 "github.com/GoogleCloudPlatform/k8s-bridge/api/v1alpha1"
	"github.com/GoogleCloudPlatform/k8s-bridge/internal/utils/refresolver"
)

const (
	testNamespace       = "slurm"
	otherNamespace      = "other-ns"
	testControllerName  = "slurm-ctrl"
	otherControllerName = "other-ctrl"
	testRestAPIName     = "slurm-restapi"
	testWMName          = "wm-test"
	testFinalizer       = "test-finalizer"
	testPriorityClass   = "prod-high"
)

func newPartitionWM(namespace, name, controller string, createdAt time.Time, partitions ...string) *k8sbridgev1alpha1.WorkloadMixing {
	mappings := make([]k8sbridgev1alpha1.PartitionMapping, 0, len(partitions))
	for _, p := range partitions {
		mappings = append(mappings, k8sbridgev1alpha1.PartitionMapping{
			Partition:  p,
			LocalQueue: "test-queue",
		})
	}
	return &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         namespace,
			CreationTimestamp: metav1.NewTime(createdAt),
		},
		Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
			ControllerRef:     corev1.LocalObjectReference{Name: controller},
			PartitionsMapping: mappings,
		},
	}
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := k8sbridgev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add k8sbridgev1alpha1 to scheme: %v", err)
	}
	if err := slinkyv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add slinkyv1beta1 to scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 to scheme: %v", err)
	}
	if err := metav1.AddMetaToScheme(scheme); err != nil {
		t.Fatalf("failed to add metav1 to scheme: %v", err)
	}
	return scheme
}

func newLocalQueueMeta(namespace, name string) *metav1.PartialObjectMetadata {
	lq := refresolver.NewLocalQueueMeta()
	lq.Namespace = namespace
	lq.Name = name
	return lq
}

func newWorkloadPriorityClassMeta(name string) *metav1.PartialObjectMetadata {
	wpc := refresolver.NewWorkloadPriorityClassMeta()
	wpc.Name = name
	return wpc
}

func TestGetRules(t *testing.T) {
	defaultRules := GetRules()
	if len(defaultRules) != 5 {
		t.Fatalf("expected 5 default rules, got %d", len(defaultRules))
	}
	if _, ok := defaultRules[0].(SlurmControllerRule); !ok {
		t.Errorf("expected rule[0] to be SlurmControllerRule, got %T", defaultRules[0])
	}
	if _, ok := defaultRules[1].(SlurmRestAPIRule); !ok {
		t.Errorf("expected rule[1] to be SlurmRestAPIRule, got %T", defaultRules[1])
	}
	if _, ok := defaultRules[2].(PartitionConflictRule); !ok {
		t.Errorf("expected rule[2] to be PartitionConflictRule, got %T", defaultRules[2])
	}
	if _, ok := defaultRules[3].(LocalQueueRule); !ok {
		t.Errorf("expected rule[3] to be LocalQueueRule, got %T", defaultRules[3])
	}
	if _, ok := defaultRules[4].(WorkloadPriorityClassRule); !ok {
		t.Errorf("expected rule[4] to be WorkloadPriorityClassRule, got %T", defaultRules[4])
	}
	for i, r := range defaultRules {
		if _, ok := r.(WatchableRule); !ok {
			t.Errorf("expected default rule[%d] (%T) to implement WatchableRule", i, r)
		}
	}
}

func TestSlurmControllerRule_Validate(t *testing.T) {
	ctx := context.Background()
	scheme := newTestScheme(t)

	wm := &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testWMName,
			Namespace: testNamespace,
		},
		Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
			ControllerRef: corev1.LocalObjectReference{
				Name: testControllerName,
			},
		},
	}

	t.Run("returns nil when referenced Controller exists and is not terminating", func(t *testing.T) {
		ctrlObj := &slinkyv1beta1.Controller{
			ObjectMeta: metav1.ObjectMeta{
				Name:      testControllerName,
				Namespace: testNamespace,
			},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ctrlObj).Build()

		failure, err := (SlurmControllerRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
	})

	t.Run("returns ControllerNotFound when referenced Controller does not exist", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(scheme).Build()

		failure, err := (SlurmControllerRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure, got nil")
		}
		if failure.Reason != ReasonSlurmControllerNotFound {
			t.Errorf("expected reason %q, got %q", ReasonSlurmControllerNotFound, failure.Reason)
		}
		expectedMsg := `Referenced Controller "slurm-ctrl" not found`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("returns ControllerNotFound when referenced Controller has DeletionTimestamp set", func(t *testing.T) {
		now := metav1.NewTime(time.Now())
		ctrlObj := &slinkyv1beta1.Controller{
			ObjectMeta: metav1.ObjectMeta{
				Name:              testControllerName,
				Namespace:         testNamespace,
				DeletionTimestamp: &now,
				Finalizers:        []string{testFinalizer},
			},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ctrlObj).Build()

		failure, err := (SlurmControllerRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure for terminating Controller, got nil")
		}
		if failure.Reason != ReasonSlurmControllerNotFound {
			t.Errorf("expected reason %q, got %q", ReasonSlurmControllerNotFound, failure.Reason)
		}
		expectedMsg := `Referenced Controller "slurm-ctrl" is being deleted`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("propagates transient client Get error", func(t *testing.T) {
		expectedErr := errors.New("apiserver timeout")
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, client client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				return expectedErr
			},
		}).Build()

		failure, err := (SlurmControllerRule{}).Validate(ctx, c, wm)
		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected error %v, got %v", expectedErr, err)
		}
		if failure != nil {
			t.Errorf("expected nil failure on client error, got %+v", failure)
		}
	})
}

func TestSlurmControllerRule_Watch(t *testing.T) {
	w := (SlurmControllerRule{}).Watch()
	if w == nil {
		t.Fatal("expected non-nil RuleWatch")
	}
	if _, ok := w.Object.(*slinkyv1beta1.Controller); !ok {
		t.Errorf("expected Watch Object to be *slinkyv1beta1.Controller, got %T", w.Object)
	}

	wm := &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testWMName,
			Namespace: testNamespace,
		},
		Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
			ControllerRef: corev1.LocalObjectReference{Name: testControllerName},
		},
	}

	matchingCtrl := &slinkyv1beta1.Controller{
		ObjectMeta: metav1.ObjectMeta{Name: testControllerName, Namespace: testNamespace},
	}
	otherNameCtrl := &slinkyv1beta1.Controller{
		ObjectMeta: metav1.ObjectMeta{Name: otherControllerName, Namespace: testNamespace},
	}
	otherNamespaceCtrl := &slinkyv1beta1.Controller{
		ObjectMeta: metav1.ObjectMeta{Name: testControllerName, Namespace: otherNamespace},
	}

	if !w.Matches(matchingCtrl, wm) {
		t.Error("expected Matches to return true for matching Controller namespace and name")
	}
	if w.Matches(otherNameCtrl, wm) {
		t.Error("expected Matches to return false for non-matching Controller name")
	}
	if w.Matches(otherNamespaceCtrl, wm) {
		t.Error("expected Matches to return false for Controller in different namespace")
	}
}

func TestSlurmRestAPIRule_Validate(t *testing.T) {
	ctx := context.Background()
	scheme := newTestScheme(t)

	wm := &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testWMName,
			Namespace: testNamespace,
		},
		Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
			ControllerRef: corev1.LocalObjectReference{
				Name: testControllerName,
			},
		},
	}

	t.Run("returns nil when a non-terminating RestApi references the Controller (even without Controller CR)", func(t *testing.T) {
		restAPI := &slinkyv1beta1.RestApi{
			ObjectMeta: metav1.ObjectMeta{
				Name:      testRestAPIName,
				Namespace: testNamespace,
			},
			Spec: slinkyv1beta1.RestApiSpec{
				ControllerRef: corev1.LocalObjectReference{Name: testControllerName},
			},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(restAPI).Build()

		failure, err := (SlurmRestAPIRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
	})

	t.Run("returns RestApiNotFound when no RestApi references the Controller", func(t *testing.T) {
		otherRestAPI := &slinkyv1beta1.RestApi{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "other-restapi",
				Namespace: testNamespace,
			},
			Spec: slinkyv1beta1.RestApiSpec{
				ControllerRef: corev1.LocalObjectReference{Name: otherControllerName},
			},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(otherRestAPI).Build()

		failure, err := (SlurmRestAPIRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure, got nil")
		}
		if failure.Reason != ReasonSlurmRestAPINotFound {
			t.Errorf("expected reason %q, got %q", ReasonSlurmRestAPINotFound, failure.Reason)
		}
		expectedMsg := `No RestApi found for Controller "slurm-ctrl"`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("returns RestApiNotFound when matching RestApi has DeletionTimestamp set", func(t *testing.T) {
		now := metav1.NewTime(time.Now())
		terminatingRestAPI := &slinkyv1beta1.RestApi{
			ObjectMeta: metav1.ObjectMeta{
				Name:              testRestAPIName,
				Namespace:         testNamespace,
				DeletionTimestamp: &now,
				Finalizers:        []string{testFinalizer},
			},
			Spec: slinkyv1beta1.RestApiSpec{
				ControllerRef: corev1.LocalObjectReference{Name: testControllerName},
			},
		}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(terminatingRestAPI).Build()

		failure, err := (SlurmRestAPIRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure for terminating RestApi, got nil")
		}
		if failure.Reason != ReasonSlurmRestAPINotFound {
			t.Errorf("expected reason %q, got %q", ReasonSlurmRestAPINotFound, failure.Reason)
		}
		expectedMsg := `RestApi for Controller "slurm-ctrl" is being deleted`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("propagates transient client List error", func(t *testing.T) {
		expectedErr := errors.New("apiserver list timeout")
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, client client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				return expectedErr
			},
		}).Build()

		failure, err := (SlurmRestAPIRule{}).Validate(ctx, c, wm)
		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected error %v, got %v", expectedErr, err)
		}
		if failure != nil {
			t.Errorf("expected nil failure on client error, got %+v", failure)
		}
	})
}

func TestSlurmRestAPIRule_Watch(t *testing.T) {
	w := (SlurmRestAPIRule{}).Watch()
	if w == nil {
		t.Fatal("expected non-nil RuleWatch")
	}
	if _, ok := w.Object.(*slinkyv1beta1.RestApi); !ok {
		t.Errorf("expected Watch Object to be *slinkyv1beta1.RestApi, got %T", w.Object)
	}

	wm := &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testWMName,
			Namespace: testNamespace,
		},
		Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
			ControllerRef: corev1.LocalObjectReference{Name: testControllerName},
		},
	}

	matchingRestAPI := &slinkyv1beta1.RestApi{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace},
		Spec:       slinkyv1beta1.RestApiSpec{ControllerRef: corev1.LocalObjectReference{Name: testControllerName}},
	}
	emptyRefRestAPI := &slinkyv1beta1.RestApi{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace},
	}
	otherRestAPI := &slinkyv1beta1.RestApi{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace},
		Spec:       slinkyv1beta1.RestApiSpec{ControllerRef: corev1.LocalObjectReference{Name: otherControllerName}},
	}
	otherNamespaceRestAPI := &slinkyv1beta1.RestApi{
		ObjectMeta: metav1.ObjectMeta{Namespace: otherNamespace},
		Spec:       slinkyv1beta1.RestApiSpec{ControllerRef: corev1.LocalObjectReference{Name: testControllerName}},
	}
	nonRestAPIObj := &corev1.Secret{}

	if !w.Matches(matchingRestAPI, wm) {
		t.Error("expected Matches to return true for matching RestApi")
	}
	if w.Matches(emptyRefRestAPI, wm) {
		t.Error("expected Matches to return false when ControllerRef.Name is empty")
	}
	if w.Matches(otherRestAPI, wm) {
		t.Error("expected Matches to return false for non-matching ControllerRef.Name")
	}
	if w.Matches(otherNamespaceRestAPI, wm) {
		t.Error("expected Matches to return false for RestApi in different namespace")
	}
	if w.Matches(nonRestAPIObj, wm) {
		t.Error("expected Matches to return false for non-RestApi object")
	}
}

func TestPartitionConflictRule_Validate(t *testing.T) {
	const (
		partGPU = "gpu"
		partCPU = "cpu"
	)

	ctx := context.Background()
	scheme := newTestScheme(t)
	t1 := time.Date(2026, time.January, 1, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	t3 := t2.Add(time.Minute)

	t.Run("returns nil when controllerRef name is empty or partitionsMapping is empty", func(t *testing.T) {
		olderEmptyCtrl := newPartitionWM(testNamespace, "wm-older", "", t1, partGPU)
		newerEmptyCtrl := newPartitionWM(testNamespace, "wm-newer", "", t2, partGPU)
		olderNormal := newPartitionWM(testNamespace, "wm-older-normal", testControllerName, t1, partGPU)
		newerNoParts := newPartitionWM(testNamespace, "wm-no-parts", testControllerName, t2)

		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(olderEmptyCtrl, newerEmptyCtrl, olderNormal, newerNoParts).Build()

		for _, wm := range []*k8sbridgev1alpha1.WorkloadMixing{newerEmptyCtrl, newerNoParts} {
			failure, err := (PartitionConflictRule{}).Validate(ctx, c, wm)
			if err != nil {
				t.Fatalf("unexpected error for %s: %v", wm.Name, err)
			}
			if failure != nil {
				t.Fatalf("expected nil ValidationFailure for %s, got %+v", wm.Name, failure)
			}
		}
	})

	t.Run("returns nil when only disjoint, other-namespace, other-controller, or deleting siblings exist", func(t *testing.T) {
		now := metav1.NewTime(t2)
		disjointWM := newPartitionWM(testNamespace, "wm-disjoint", testControllerName, t1, partCPU)
		otherNsWM := newPartitionWM(otherNamespace, "wm-other-ns", testControllerName, t1, partGPU)
		otherCtrlWM := newPartitionWM(testNamespace, "wm-other-ctrl", otherControllerName, t1, partGPU)
		deletingWM := newPartitionWM(testNamespace, "wm-deleting", testControllerName, t1, partGPU)
		deletingWM.DeletionTimestamp = &now
		deletingWM.Finalizers = []string{testFinalizer}
		targetWM := newPartitionWM(testNamespace, testWMName, testControllerName, t2, partGPU)

		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(disjointWM, otherNsWM, otherCtrlWM, deletingWM, targetWM).Build()

		failure, err := (PartitionConflictRule{}).Validate(ctx, c, targetWM)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
	})

	t.Run("older WorkloadMixing wins independent of Available status and newer fails with PartitionConflict", func(t *testing.T) {
		older := newPartitionWM(testNamespace, "wm-older", testControllerName, t1, partGPU)
		older.Status.Conditions = []metav1.Condition{{
			Type:   k8sbridgev1alpha1.ConditionTypeAvailable,
			Status: metav1.ConditionFalse,
		}}
		newer := newPartitionWM(testNamespace, "wm-newer", testControllerName, t2, partGPU)
		newer.Status.Conditions = []metav1.Condition{{
			Type:   k8sbridgev1alpha1.ConditionTypeAvailable,
			Status: metav1.ConditionTrue,
		}}
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(older, newer).Build()

		failure, err := (PartitionConflictRule{}).Validate(ctx, c, older)
		if err != nil {
			t.Fatalf("unexpected error validating older WM: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected older WM to win, got %+v", failure)
		}

		failure, err = (PartitionConflictRule{}).Validate(ctx, c, newer)
		if err != nil {
			t.Fatalf("unexpected error validating newer WM: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure for newer WM, got nil")
		}
		if failure.Reason != ReasonPartitionConflict {
			t.Errorf("expected reason %q, got %q", ReasonPartitionConflict, failure.Reason)
		}
		expectedMsg := `Partition "gpu" is already claimed by WorkloadMixing "wm-older"`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("breaks equal CreationTimestamp ties lexicographically by metadata.name", func(t *testing.T) {
		alpha := newPartitionWM(testNamespace, "wm-alpha", testControllerName, t1, partGPU)
		beta := newPartitionWM(testNamespace, "wm-beta", testControllerName, t1, partGPU)
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(beta, alpha).Build()

		failure, err := (PartitionConflictRule{}).Validate(ctx, c, alpha)
		if err != nil {
			t.Fatalf("unexpected error validating alpha: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected lexicographically earlier WM to win, got %+v", failure)
		}

		failure, err = (PartitionConflictRule{}).Validate(ctx, c, beta)
		if err != nil {
			t.Fatalf("unexpected error validating beta: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure for lexicographically later WM, got nil")
		}
		if failure.Reason != ReasonPartitionConflict {
			t.Errorf("expected reason %q, got %q", ReasonPartitionConflict, failure.Reason)
		}
		expectedMsg := `Partition "gpu" is already claimed by WorkloadMixing "wm-alpha"`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("orders multiple conflicts deterministically and cites highest-precedence owner per partition", func(t *testing.T) {
		// Name the oldest WM "wm-z" so it sorts after "wm-a" in List results, ensuring precedence (not list order) picks it.
		oldest := newPartitionWM(testNamespace, "wm-z", testControllerName, t1, partGPU)
		middle := newPartitionWM(testNamespace, "wm-a", testControllerName, t2, partGPU, partCPU)
		newest := newPartitionWM(testNamespace, "wm-m", testControllerName, t3, partGPU, partCPU)
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(middle, oldest, newest).Build()

		failure, err := (PartitionConflictRule{}).Validate(ctx, c, newest)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure, got nil")
		}
		if failure.Reason != ReasonPartitionConflict {
			t.Errorf("expected reason %q, got %q", ReasonPartitionConflict, failure.Reason)
		}
		expectedMsg := `Partition "cpu" is already claimed by WorkloadMixing "wm-a"; Partition "gpu" is already claimed by WorkloadMixing "wm-z"`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("propagates transient client List error", func(t *testing.T) {
		expectedErr := errors.New("apiserver list timeout")
		wm := newPartitionWM(testNamespace, testWMName, testControllerName, t1, partGPU)
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			List: func(_ context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
				return expectedErr
			},
		}).Build()

		failure, err := (PartitionConflictRule{}).Validate(ctx, c, wm)
		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected error %v, got %v", expectedErr, err)
		}
		if failure != nil {
			t.Errorf("expected nil failure on client error, got %+v", failure)
		}
	})
}

func TestPartitionConflictRule_Watch(t *testing.T) {
	w := (PartitionConflictRule{}).Watch()
	if w == nil {
		t.Fatal("expected non-nil RuleWatch")
	}
	if _, ok := w.Object.(*k8sbridgev1alpha1.WorkloadMixing); !ok {
		t.Errorf("expected Watch Object to be *k8sbridgev1alpha1.WorkloadMixing, got %T", w.Object)
	}
	if len(w.Opts) == 0 {
		t.Error("expected Watch Opts to configure a predicate")
	}

	wm := newPartitionWM(testNamespace, testWMName, testControllerName, time.Time{})
	emptyCtrlWM := newPartitionWM(testNamespace, testWMName, "", time.Time{})

	matchingSibling := newPartitionWM(testNamespace, "wm-sibling", testControllerName, time.Time{})
	selfEvent := newPartitionWM(testNamespace, testWMName, testControllerName, time.Time{})
	emptyRefEvent := newPartitionWM(testNamespace, "wm-empty-ref", "", time.Time{})
	otherCtrlEvent := newPartitionWM(testNamespace, "wm-other-ctrl", otherControllerName, time.Time{})
	otherNsEvent := newPartitionWM(otherNamespace, "wm-sibling", testControllerName, time.Time{})
	nonWMObj := &corev1.Secret{}

	if !w.Matches(matchingSibling, wm) {
		t.Error("expected Matches to return true for sibling WorkloadMixing on same controller")
	}
	if w.Matches(selfEvent, wm) {
		t.Error("expected Matches to return false for self")
	}
	if w.Matches(emptyRefEvent, emptyCtrlWM) {
		t.Error("expected Matches to return false when controllerRef.name is empty")
	}
	if w.Matches(otherCtrlEvent, wm) {
		t.Error("expected Matches to return false for different controllerRef.name")
	}
	if w.Matches(otherNsEvent, wm) {
		t.Error("expected Matches to return false for different namespace")
	}
	if w.Matches(nonWMObj, wm) {
		t.Error("expected Matches to return false for non-WorkloadMixing object")
	}
}

func TestLocalQueueRule_Validate(t *testing.T) {
	ctx := context.Background()
	scheme := newTestScheme(t)

	newWM := func(mappings ...k8sbridgev1alpha1.PartitionMapping) *k8sbridgev1alpha1.WorkloadMixing {
		return &k8sbridgev1alpha1.WorkloadMixing{
			ObjectMeta: metav1.ObjectMeta{
				Name:      testWMName,
				Namespace: testNamespace,
			},
			Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
				ControllerRef:     corev1.LocalObjectReference{Name: testControllerName},
				PartitionsMapping: mappings,
			},
		}
	}

	t.Run("returns nil and makes zero Get calls when partitionsMapping is empty", func(t *testing.T) {
		getCalls := 0
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				getCalls++
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()

		failure, err := (LocalQueueRule{}).Validate(ctx, c, newWM())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
		if getCalls != 0 {
			t.Errorf("expected 0 Get calls, got %d", getCalls)
		}
	})

	t.Run("returns nil when all referenced LocalQueues exist and are not terminating", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
			newLocalQueueMeta(testNamespace, "q1"),
			newLocalQueueMeta(testNamespace, "q2"),
		).Build()

		wm := newWM(
			k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1"},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p2", LocalQueue: "q2"},
		)
		failure, err := (LocalQueueRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
	})

	t.Run("deduplicates Get calls when multiple partitions reference the same LocalQueue", func(t *testing.T) {
		getCalls := 0
		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(newLocalQueueMeta(testNamespace, "shared-q")).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					getCalls++
					return cl.Get(ctx, key, obj, opts...)
				},
			}).Build()

		wm := newWM(
			k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "shared-q"},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p2", LocalQueue: "shared-q"},
		)
		failure, err := (LocalQueueRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
		if getCalls != 1 {
			t.Errorf("expected 1 Get call for deduplicated queue, got %d", getCalls)
		}
	})

	t.Run("returns LocalQueueNotFound when queue exists only in another namespace", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(newLocalQueueMeta(otherNamespace, "missing-q")).
			Build()

		wm := newWM(k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "missing-q"})
		failure, err := (LocalQueueRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure, got nil")
		}
		if failure.Reason != ReasonLocalQueueNotFound {
			t.Errorf("expected reason %q, got %q", ReasonLocalQueueNotFound, failure.Reason)
		}
		expectedMsg := `LocalQueue "missing-q" not found (partition: "p1")`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("returns LocalQueueNotFound when queue has DeletionTimestamp set", func(t *testing.T) {
		now := metav1.NewTime(time.Now())
		terminatingLQ := newLocalQueueMeta(testNamespace, "terminating-q")
		terminatingLQ.DeletionTimestamp = &now
		terminatingLQ.Finalizers = []string{testFinalizer}

		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(terminatingLQ).Build()
		wm := newWM(k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "terminating-q"})

		failure, err := (LocalQueueRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure for terminating LocalQueue, got nil")
		}
		if failure.Reason != ReasonLocalQueueNotFound {
			t.Errorf("expected reason %q, got %q", ReasonLocalQueueNotFound, failure.Reason)
		}
		expectedMsg := `LocalQueue "terminating-q" is being deleted (partition: "p1")`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("formats multiple missing and terminating queues deterministically in partitionsMapping order", func(t *testing.T) {
		now := metav1.NewTime(time.Now())
		terminatingQ1 := newLocalQueueMeta(testNamespace, "q1")
		terminatingQ1.DeletionTimestamp = &now
		terminatingQ1.Finalizers = []string{testFinalizer}

		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(terminatingQ1).Build()
		wm := newWM(
			k8sbridgev1alpha1.PartitionMapping{Partition: "p3", LocalQueue: "q2"},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1"},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p2", LocalQueue: "q2"},
		)

		failure, err := (LocalQueueRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure, got nil")
		}
		if failure.Reason != ReasonLocalQueueNotFound {
			t.Errorf("expected reason %q, got %q", ReasonLocalQueueNotFound, failure.Reason)
		}
		expectedMsg := `LocalQueue "q2" not found (partitions: "p3", "p2"); LocalQueue "q1" is being deleted (partition: "p1")`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("guards empty localQueue name without issuing client Get", func(t *testing.T) {
		getCalls := 0
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				getCalls++
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()

		wm := newWM(k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: ""})
		failure, err := (LocalQueueRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure, got nil")
		}
		if failure.Reason != ReasonLocalQueueNotFound {
			t.Errorf("expected reason %q, got %q", ReasonLocalQueueNotFound, failure.Reason)
		}
		expectedMsg := `LocalQueue "" not found (partition: "p1")`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
		if getCalls != 0 {
			t.Errorf("expected 0 Get calls for empty localQueue name, got %d", getCalls)
		}
	})

	t.Run("propagates transient client Get error without returning partial failure", func(t *testing.T) {
		expectedErr := errors.New("apiserver timeout")
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if key.Name == "q2" {
					return expectedErr
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()

		wm := newWM(
			k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1"},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p2", LocalQueue: "q2"},
		)
		failure, err := (LocalQueueRule{}).Validate(ctx, c, wm)
		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected error %v, got %v", expectedErr, err)
		}
		if failure != nil {
			t.Errorf("expected nil failure on client error, got %+v", failure)
		}
	})
}

func TestLocalQueueRule_Watch(t *testing.T) {
	w := (LocalQueueRule{}).Watch()
	if w == nil {
		t.Fatal("expected non-nil RuleWatch")
	}

	metaObj, ok := w.Object.(*metav1.PartialObjectMetadata)
	if !ok {
		t.Fatalf("expected Watch Object to be *metav1.PartialObjectMetadata, got %T", w.Object)
	}
	if metaObj.GroupVersionKind() != refresolver.LocalQueueGVK {
		t.Errorf("expected Watch Object GVK %v, got %v", refresolver.LocalQueueGVK, metaObj.GroupVersionKind())
	}

	if len(w.Opts) != 2 {
		t.Fatalf("expected 2 Watch Opts, got %d", len(w.Opts))
	}
	if w.Opts[0] != builder.OnlyMetadata {
		t.Errorf("expected Watch Opts[0] to be builder.OnlyMetadata, got %#v", w.Opts[0])
	}
	if _, ok := w.Opts[1].(builder.Predicates); !ok {
		t.Errorf("expected Watch Opts[1] to be builder.Predicates, got %T", w.Opts[1])
	}

	wm := &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testWMName,
			Namespace: testNamespace,
		},
		Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
			PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
				{Partition: "p1", LocalQueue: "q1"},
				{Partition: "p2", LocalQueue: ""},
			},
		},
	}
	emptyWM := &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testWMName,
			Namespace: testNamespace,
		},
	}

	if !w.Matches(newLocalQueueMeta(testNamespace, "q1"), wm) {
		t.Error("expected Matches to return true for matching namespace and referenced LocalQueue")
	}
	if w.Matches(newLocalQueueMeta(testNamespace, "unreferenced-q"), wm) {
		t.Error("expected Matches to return false for unreferenced LocalQueue")
	}
	if w.Matches(newLocalQueueMeta(otherNamespace, "q1"), wm) {
		t.Error("expected Matches to return false for LocalQueue in different namespace")
	}
	if w.Matches(newLocalQueueMeta(testNamespace, ""), wm) {
		t.Error("expected Matches to return false for empty eventObj name even when wm has empty localQueue")
	}
	if w.Matches(newLocalQueueMeta(testNamespace, "q1"), emptyWM) {
		t.Error("expected Matches to return false for empty partitionsMapping")
	}
}

func TestWorkloadPriorityClassRule_Validate(t *testing.T) {
	ctx := context.Background()
	scheme := newTestScheme(t)

	newWM := func(mappings ...k8sbridgev1alpha1.PartitionMapping) *k8sbridgev1alpha1.WorkloadMixing {
		return &k8sbridgev1alpha1.WorkloadMixing{
			ObjectMeta: metav1.ObjectMeta{
				Name:      testWMName,
				Namespace: testNamespace,
			},
			Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
				ControllerRef:     corev1.LocalObjectReference{Name: testControllerName},
				PartitionsMapping: mappings,
			},
		}
	}

	t.Run("returns nil and makes zero Get calls when partitionsMapping is empty", func(t *testing.T) {
		getCalls := 0
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				getCalls++
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()

		failure, err := (WorkloadPriorityClassRule{}).Validate(ctx, c, newWM())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
		if getCalls != 0 {
			t.Errorf("expected 0 Get calls, got %d", getCalls)
		}
	})

	t.Run("returns nil and makes zero Get calls when all partitions omit workloadPriorityClass", func(t *testing.T) {
		getCalls := 0
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				getCalls++
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()

		wm := newWM(
			k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1"},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p2", LocalQueue: "q2", WorkloadPriorityClass: ""},
		)
		failure, err := (WorkloadPriorityClassRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
		if getCalls != 0 {
			t.Errorf("expected 0 Get calls, got %d", getCalls)
		}
	})

	t.Run("skips omitted entries and validates existing non-terminating priority classes", func(t *testing.T) {
		getCalls := 0
		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(newWorkloadPriorityClassMeta(testPriorityClass)).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					getCalls++
					return cl.Get(ctx, key, obj, opts...)
				},
			}).Build()

		wm := newWM(
			k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1", WorkloadPriorityClass: ""},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p2", LocalQueue: "q1", WorkloadPriorityClass: testPriorityClass},
		)
		failure, err := (WorkloadPriorityClassRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
		if getCalls != 1 {
			t.Errorf("expected 1 Get call, got %d", getCalls)
		}
	})

	t.Run("deduplicates Get calls when multiple partitions reference the same priority class", func(t *testing.T) {
		getCalls := 0
		c := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(newWorkloadPriorityClassMeta(testPriorityClass)).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					getCalls++
					return cl.Get(ctx, key, obj, opts...)
				},
			}).Build()

		wm := newWM(
			k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1", WorkloadPriorityClass: testPriorityClass},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p2", LocalQueue: "q2", WorkloadPriorityClass: testPriorityClass},
		)
		failure, err := (WorkloadPriorityClassRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure != nil {
			t.Fatalf("expected nil ValidationFailure, got %+v", failure)
		}
		if getCalls != 1 {
			t.Errorf("expected 1 Get call for deduplicated priority class, got %d", getCalls)
		}
	})

	t.Run("returns WorkloadPriorityClassNotFound when referenced priority class is missing", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(scheme).Build()
		wm := newWM(k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1", WorkloadPriorityClass: "missing-prio"})

		failure, err := (WorkloadPriorityClassRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure, got nil")
		}
		if failure.Reason != ReasonWorkloadPriorityClassNotFound {
			t.Errorf("expected reason %q, got %q", ReasonWorkloadPriorityClassNotFound, failure.Reason)
		}
		expectedMsg := `WorkloadPriorityClass "missing-prio" not found (partition: "p1")`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("returns WorkloadPriorityClassNotFound when priority class has DeletionTimestamp set", func(t *testing.T) {
		now := metav1.NewTime(time.Now())
		terminatingWPC := newWorkloadPriorityClassMeta("terminating-prio")
		terminatingWPC.DeletionTimestamp = &now
		terminatingWPC.Finalizers = []string{testFinalizer}

		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(terminatingWPC).Build()
		wm := newWM(k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1", WorkloadPriorityClass: "terminating-prio"})

		failure, err := (WorkloadPriorityClassRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure for terminating WorkloadPriorityClass, got nil")
		}
		if failure.Reason != ReasonWorkloadPriorityClassNotFound {
			t.Errorf("expected reason %q, got %q", ReasonWorkloadPriorityClassNotFound, failure.Reason)
		}
		expectedMsg := `WorkloadPriorityClass "terminating-prio" is being deleted (partition: "p1")`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("formats multiple missing and terminating priority classes deterministically in partitionsMapping order", func(t *testing.T) {
		now := metav1.NewTime(time.Now())
		terminatingPrio1 := newWorkloadPriorityClassMeta("prio1")
		terminatingPrio1.DeletionTimestamp = &now
		terminatingPrio1.Finalizers = []string{testFinalizer}

		c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(terminatingPrio1).Build()
		wm := newWM(
			k8sbridgev1alpha1.PartitionMapping{Partition: "p0", LocalQueue: "q1", WorkloadPriorityClass: ""},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p3", LocalQueue: "q1", WorkloadPriorityClass: "prio2"},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1", WorkloadPriorityClass: "prio1"},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p2", LocalQueue: "q1", WorkloadPriorityClass: "prio2"},
		)

		failure, err := (WorkloadPriorityClassRule{}).Validate(ctx, c, wm)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if failure == nil {
			t.Fatal("expected ValidationFailure, got nil")
		}
		if failure.Reason != ReasonWorkloadPriorityClassNotFound {
			t.Errorf("expected reason %q, got %q", ReasonWorkloadPriorityClassNotFound, failure.Reason)
		}
		expectedMsg := `WorkloadPriorityClass "prio2" not found (partitions: "p3", "p2"); WorkloadPriorityClass "prio1" is being deleted (partition: "p1")`
		if failure.Message != expectedMsg {
			t.Errorf("expected message %q, got %q", expectedMsg, failure.Message)
		}
	})

	t.Run("propagates transient client Get error without returning partial failure", func(t *testing.T) {
		expectedErr := errors.New("apiserver timeout")
		c := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if key.Name == "err-prio" {
					return expectedErr
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()

		wm := newWM(
			k8sbridgev1alpha1.PartitionMapping{Partition: "p1", LocalQueue: "q1", WorkloadPriorityClass: "missing-prio"},
			k8sbridgev1alpha1.PartitionMapping{Partition: "p2", LocalQueue: "q1", WorkloadPriorityClass: "err-prio"},
		)
		failure, err := (WorkloadPriorityClassRule{}).Validate(ctx, c, wm)
		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected error %v, got %v", expectedErr, err)
		}
		if failure != nil {
			t.Errorf("expected nil failure on client error, got %+v", failure)
		}
	})
}

func TestWorkloadPriorityClassRule_Watch(t *testing.T) {
	w := (WorkloadPriorityClassRule{}).Watch()
	if w == nil {
		t.Fatal("expected non-nil RuleWatch")
	}

	metaObj, ok := w.Object.(*metav1.PartialObjectMetadata)
	if !ok {
		t.Fatalf("expected Watch Object to be *metav1.PartialObjectMetadata, got %T", w.Object)
	}
	if metaObj.GroupVersionKind() != refresolver.WorkloadPriorityClassGVK {
		t.Errorf("expected Watch Object GVK %v, got %v", refresolver.WorkloadPriorityClassGVK, metaObj.GroupVersionKind())
	}

	if len(w.Opts) != 2 {
		t.Fatalf("expected 2 Watch Opts, got %d", len(w.Opts))
	}
	if w.Opts[0] != builder.OnlyMetadata {
		t.Errorf("expected Watch Opts[0] to be builder.OnlyMetadata, got %#v", w.Opts[0])
	}
	if _, ok := w.Opts[1].(builder.Predicates); !ok {
		t.Errorf("expected Watch Opts[1] to be builder.Predicates, got %T", w.Opts[1])
	}

	wmNS1 := &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testWMName,
			Namespace: testNamespace,
		},
		Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
			PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
				{Partition: "p0", LocalQueue: "q1", WorkloadPriorityClass: ""},
				{Partition: "p1", LocalQueue: "q1", WorkloadPriorityClass: testPriorityClass},
			},
		},
	}
	wmNS2 := &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testWMName,
			Namespace: otherNamespace,
		},
		Spec: k8sbridgev1alpha1.WorkloadMixingSpec{
			PartitionsMapping: []k8sbridgev1alpha1.PartitionMapping{
				{Partition: "p0", LocalQueue: "q1", WorkloadPriorityClass: ""},
				{Partition: "p1", LocalQueue: "q1", WorkloadPriorityClass: testPriorityClass},
			},
		},
	}
	emptyWM := &k8sbridgev1alpha1.WorkloadMixing{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testWMName,
			Namespace: testNamespace,
		},
	}

	matchingEvent := newWorkloadPriorityClassMeta(testPriorityClass)
	if !w.Matches(matchingEvent, wmNS1) {
		t.Error("expected Matches to return true for referenced WorkloadPriorityClass in testNamespace")
	}
	if !w.Matches(matchingEvent, wmNS2) {
		t.Error("expected Matches to return true for referenced WorkloadPriorityClass in otherNamespace")
	}
	if w.Matches(newWorkloadPriorityClassMeta("unreferenced-prio"), wmNS1) {
		t.Error("expected Matches to return false for unreferenced WorkloadPriorityClass")
	}
	if w.Matches(newWorkloadPriorityClassMeta(""), wmNS1) {
		t.Error("expected Matches to return false for empty eventObj name even when wm has omitted workloadPriorityClass")
	}
	if w.Matches(matchingEvent, emptyWM) {
		t.Error("expected Matches to return false for empty partitionsMapping")
	}
}

func TestPredicates(t *testing.T) {
	now := metav1.NewTime(time.Now())
	baseObj := &slinkyv1beta1.Controller{
		ObjectMeta: metav1.ObjectMeta{
			Name:       testControllerName,
			Generation: 1,
		},
	}
	statusUpdatedObj := &slinkyv1beta1.Controller{
		ObjectMeta: metav1.ObjectMeta{
			Name:            testControllerName,
			Generation:      1,
			ResourceVersion: "2",
		},
	}
	specUpdatedObj := &slinkyv1beta1.Controller{
		ObjectMeta: metav1.ObjectMeta{
			Name:       testControllerName,
			Generation: 2,
		},
	}
	deletingObj := &slinkyv1beta1.Controller{
		ObjectMeta: metav1.ObjectMeta{
			Name:              testControllerName,
			Generation:        1,
			DeletionTimestamp: &now,
		},
	}

	t.Run("ExistencePredicate", func(t *testing.T) {
		p := ExistencePredicate()
		if !p.Create(event.CreateEvent{Object: baseObj}) {
			t.Error("expected Create to return true")
		}
		if !p.Delete(event.DeleteEvent{Object: baseObj}) {
			t.Error("expected Delete to return true")
		}
		if p.Generic(event.GenericEvent{Object: baseObj}) {
			t.Error("expected Generic to return false")
		}
		if p.Update(event.UpdateEvent{ObjectOld: baseObj, ObjectNew: statusUpdatedObj}) {
			t.Error("expected Update on status-only change to return false")
		}
		if p.Update(event.UpdateEvent{ObjectOld: baseObj, ObjectNew: specUpdatedObj}) {
			t.Error("expected Update on generation-only change to return false for ExistencePredicate")
		}
		if !p.Update(event.UpdateEvent{ObjectOld: baseObj, ObjectNew: deletingObj}) {
			t.Error("expected Update on DeletionTimestamp transition to return true")
		}
	})

	t.Run("SpecOrExistencePredicate", func(t *testing.T) {
		p := SpecOrExistencePredicate()
		if !p.Create(event.CreateEvent{Object: baseObj}) {
			t.Error("expected Create to return true")
		}
		if !p.Delete(event.DeleteEvent{Object: baseObj}) {
			t.Error("expected Delete to return true")
		}
		if p.Generic(event.GenericEvent{Object: baseObj}) {
			t.Error("expected Generic to return false")
		}
		if p.Update(event.UpdateEvent{ObjectOld: baseObj, ObjectNew: statusUpdatedObj}) {
			t.Error("expected Update on status-only change to return false")
		}
		if !p.Update(event.UpdateEvent{ObjectOld: baseObj, ObjectNew: specUpdatedObj}) {
			t.Error("expected Update on generation change to return true for SpecOrExistencePredicate")
		}
		if !p.Update(event.UpdateEvent{ObjectOld: baseObj, ObjectNew: deletingObj}) {
			t.Error("expected Update on DeletionTimestamp transition to return true")
		}
	})
}
