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
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	k8sbridgev1alpha1 "github.com/GoogleCloudPlatform/k8s-bridge/api/v1alpha1"
	"github.com/GoogleCloudPlatform/k8s-bridge/internal/utils/refresolver"
)

// ReasonWorkloadPriorityClassNotFound indicates one or more referenced Kueue WorkloadPriorityClass resources do not exist or are terminating.
const ReasonWorkloadPriorityClassNotFound = "WorkloadPriorityClassNotFound"

// WorkloadPriorityClassRule validates that every non-empty Kueue WorkloadPriorityClass referenced by a WorkloadMixing exists and is not terminating.
type WorkloadPriorityClassRule struct{}

// Validate checks whether all non-empty referenced WorkloadPriorityClasses exist and are not terminating.
func (WorkloadPriorityClassRule) Validate(ctx context.Context, reader client.Reader, wm *k8sbridgev1alpha1.WorkloadMixing) (*ValidationFailure, error) {
	classOrder := make([]string, 0, len(wm.Spec.PartitionsMapping))
	classPartitions := make(map[string][]string, len(wm.Spec.PartitionsMapping))
	for _, pm := range wm.Spec.PartitionsMapping {
		if pm.WorkloadPriorityClass == "" {
			continue
		}
		if _, seen := classPartitions[pm.WorkloadPriorityClass]; !seen {
			classOrder = append(classOrder, pm.WorkloadPriorityClass)
		}
		classPartitions[pm.WorkloadPriorityClass] = append(classPartitions[pm.WorkloadPriorityClass], pm.Partition)
	}

	if len(classOrder) == 0 {
		return nil, nil
	}

	logger := log.FromContext(ctx)
	resolver := refresolver.New(reader)
	messages := make([]string, 0, len(classOrder))

	for _, className := range classOrder {
		partitions := classPartitions[className]
		wpcMeta, err := resolver.GetWorkloadPriorityClassMeta(ctx, className)
		if err != nil {
			if apierrors.IsNotFound(err) {
				logger.V(1).Info("Referenced WorkloadPriorityClass not found", "workloadPriorityClass", className)
				messages = append(messages, formatResourcePartitionsFailure("WorkloadPriorityClass", className, resourceStateNotFound, partitions))
				continue
			}
			return nil, err
		}

		if !wpcMeta.DeletionTimestamp.IsZero() {
			logger.V(1).Info("Referenced WorkloadPriorityClass is terminating", "workloadPriorityClass", className)
			messages = append(messages, formatResourcePartitionsFailure("WorkloadPriorityClass", className, resourceStateBeingDeleted, partitions))
		}
	}

	if len(messages) == 0 {
		return nil, nil
	}

	return &ValidationFailure{
		Reason:  ReasonWorkloadPriorityClassNotFound,
		Message: strings.Join(messages, "; "),
	}, nil
}

// Watch returns the metadata-only watch configuration for cluster-scoped Kueue WorkloadPriorityClass resources.
func (WorkloadPriorityClassRule) Watch() *RuleWatch {
	return &RuleWatch{
		Object: refresolver.NewWorkloadPriorityClassMeta(),
		Opts:   []builder.WatchesOption{builder.OnlyMetadata, builder.WithPredicates(ExistencePredicate())},
		Matches: func(eventObj client.Object, wm *k8sbridgev1alpha1.WorkloadMixing) bool {
			className := eventObj.GetName()
			if className == "" {
				return false
			}
			for _, pm := range wm.Spec.PartitionsMapping {
				if pm.WorkloadPriorityClass == className {
					return true
				}
			}
			return false
		},
	}
}
