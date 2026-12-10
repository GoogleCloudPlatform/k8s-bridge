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

package refresolver

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestRefResolver_GetSecret(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	secretName := "test-secret"
	secretNamespace := "default"

	existingSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: secretNamespace,
		},
		Data: map[string][]byte{
			"token": []byte("test-token-value"),
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existingSecret).Build()
	resolver := New(fakeClient)
	ctx := context.Background()

	t.Run("successfully resolves existing secret", func(t *testing.T) {
		ref := corev1.LocalObjectReference{Name: secretName}
		secret, err := resolver.GetSecret(ctx, ref, secretNamespace)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if secret.Name != secretName {
			t.Errorf("expected secret name %q, got %q", secretName, secret.Name)
		}
		if string(secret.Data["token"]) != "test-token-value" {
			t.Errorf("expected token value %q, got %q", "test-token-value", string(secret.Data["token"]))
		}
	})

	t.Run("returns error when secret does not exist", func(t *testing.T) {
		ref := corev1.LocalObjectReference{Name: "non-existent-secret"}
		_, err := resolver.GetSecret(ctx, ref, secretNamespace)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestRefResolver_GetLocalQueueMeta(t *testing.T) {
	const (
		queueName = "test-queue"
		queueNS   = "slurm"
	)

	expectedGVK := schema.GroupVersionKind{
		Group:   "kueue.x-k8s.io",
		Version: "v1beta2",
		Kind:    "LocalQueue",
	}
	if LocalQueueGVK != expectedGVK {
		t.Fatalf("expected LocalQueueGVK %v, got %v", expectedGVK, LocalQueueGVK)
	}

	scheme := runtime.NewScheme()
	if err := metav1.AddMetaToScheme(scheme); err != nil {
		t.Fatalf("failed to add meta v1 to scheme: %v", err)
	}

	existingLQ := NewLocalQueueMeta()
	existingLQ.Name = queueName
	existingLQ.Namespace = queueNS

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existingLQ).Build()
	resolver := New(fakeClient)
	ctx := context.Background()

	t.Run("found", func(t *testing.T) {
		got, err := resolver.GetLocalQueueMeta(ctx, queueNS, queueName)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got == nil {
			t.Fatal("expected non-nil metadata, got nil")
		}
		if got.Name != queueName {
			t.Errorf("expected name %q, got %q", queueName, got.Name)
		}
		if got.Namespace != queueNS {
			t.Errorf("expected namespace %q, got %q", queueNS, got.Namespace)
		}
		if got.GroupVersionKind() != LocalQueueGVK {
			t.Errorf("expected GVK %v, got %v", LocalQueueGVK, got.GroupVersionKind())
		}
	})

	t.Run("not found", func(t *testing.T) {
		got, err := resolver.GetLocalQueueMeta(ctx, queueNS, "missing-queue")
		if got != nil {
			t.Errorf("expected nil metadata, got %+v", got)
		}
		if !apierrors.IsNotFound(err) {
			t.Fatalf("expected NotFound error, got %v", err)
		}
	})

	t.Run("different namespace", func(t *testing.T) {
		got, err := resolver.GetLocalQueueMeta(ctx, "other-ns", queueName)
		if got != nil {
			t.Errorf("expected nil metadata, got %+v", got)
		}
		if !apierrors.IsNotFound(err) {
			t.Fatalf("expected NotFound error, got %v", err)
		}
	})

	t.Run("transient Get error", func(t *testing.T) {
		expectedErr := errors.New("apiserver timeout")
		errClient := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
				return expectedErr
			},
		}).Build()

		got, err := New(errClient).GetLocalQueueMeta(ctx, queueNS, queueName)
		if got != nil {
			t.Errorf("expected nil metadata on error, got %+v", got)
		}
		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected error %v, got %v", expectedErr, err)
		}
	})
}

func TestRefResolver_GetWorkloadPriorityClassMeta(t *testing.T) {
	const className = "prod-high"

	expectedGVK := schema.GroupVersionKind{
		Group:   "kueue.x-k8s.io",
		Version: "v1beta2",
		Kind:    "WorkloadPriorityClass",
	}
	if WorkloadPriorityClassGVK != expectedGVK {
		t.Fatalf("expected WorkloadPriorityClassGVK %v, got %v", expectedGVK, WorkloadPriorityClassGVK)
	}

	scheme := runtime.NewScheme()
	if err := metav1.AddMetaToScheme(scheme); err != nil {
		t.Fatalf("failed to add meta v1 to scheme: %v", err)
	}

	existingWPC := NewWorkloadPriorityClassMeta()
	existingWPC.Name = className

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existingWPC).Build()
	resolver := New(fakeClient)
	ctx := context.Background()

	t.Run("found", func(t *testing.T) {
		got, err := resolver.GetWorkloadPriorityClassMeta(ctx, className)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got == nil {
			t.Fatal("expected non-nil metadata, got nil")
		}
		if got.Name != className {
			t.Errorf("expected name %q, got %q", className, got.Name)
		}
		if got.Namespace != "" {
			t.Errorf("expected empty namespace, got %q", got.Namespace)
		}
		if got.GroupVersionKind() != WorkloadPriorityClassGVK {
			t.Errorf("expected GVK %v, got %v", WorkloadPriorityClassGVK, got.GroupVersionKind())
		}
	})

	t.Run("not found", func(t *testing.T) {
		got, err := resolver.GetWorkloadPriorityClassMeta(ctx, "missing-prio")
		if got != nil {
			t.Errorf("expected nil metadata, got %+v", got)
		}
		if !apierrors.IsNotFound(err) {
			t.Fatalf("expected NotFound error, got %v", err)
		}
	})

	t.Run("transient Get error", func(t *testing.T) {
		expectedErr := errors.New("apiserver timeout")
		errClient := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
				return expectedErr
			},
		}).Build()

		got, err := New(errClient).GetWorkloadPriorityClassMeta(ctx, className)
		if got != nil {
			t.Errorf("expected nil metadata on error, got %+v", got)
		}
		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected error %v, got %v", expectedErr, err)
		}
	})
}
