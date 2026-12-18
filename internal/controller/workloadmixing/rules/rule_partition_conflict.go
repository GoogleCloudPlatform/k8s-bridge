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
	"fmt"
	"maps"
	"slices"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	k8sbridgev1alpha1 "github.com/GoogleCloudPlatform/k8s-bridge/api/v1alpha1"
)

// ReasonPartitionConflict indicates another WorkloadMixing with higher precedence already claims one or more partitions.
const ReasonPartitionConflict = "PartitionConflict"

// PartitionConflictRule validates that no sibling WorkloadMixing with higher precedence claims an overlapping Slurm partition
// for the same Slurm Controller.
type PartitionConflictRule struct{}

// Validate checks whether any non-deleting sibling WorkloadMixing with higher precedence claims an overlapping partition.
func (PartitionConflictRule) Validate(ctx context.Context, reader client.Reader, wm *k8sbridgev1alpha1.WorkloadMixing) (*ValidationFailure, error) {
	if wm.Spec.ControllerRef.Name == "" || len(wm.Spec.PartitionsMapping) == 0 {
		return nil, nil
	}

	ownPartitions := make(map[string]struct{}, len(wm.Spec.PartitionsMapping))
	for _, pm := range wm.Spec.PartitionsMapping {
		if pm.Partition != "" {
			ownPartitions[pm.Partition] = struct{}{}
		}
	}
	if len(ownPartitions) == 0 {
		return nil, nil
	}

	wmList := &k8sbridgev1alpha1.WorkloadMixingList{}
	if err := reader.List(ctx, wmList, client.InNamespace(wm.Namespace)); err != nil {
		return nil, err
	}

	owners := make(map[string]*k8sbridgev1alpha1.WorkloadMixing)
	for i := range wmList.Items {
		other := &wmList.Items[i]
		if other.Name == wm.Name ||
			!other.DeletionTimestamp.IsZero() ||
			other.Spec.ControllerRef.Name != wm.Spec.ControllerRef.Name ||
			!hasPrecedence(other, wm) {
			continue
		}

		for _, pm := range other.Spec.PartitionsMapping {
			if _, ok := ownPartitions[pm.Partition]; !ok {
				continue
			}
			if current, exists := owners[pm.Partition]; !exists || hasPrecedence(other, current) {
				owners[pm.Partition] = other
			}
		}
	}

	if len(owners) == 0 {
		return nil, nil
	}

	partitions := slices.Sorted(maps.Keys(owners))
	messages := make([]string, 0, len(partitions))
	for _, partition := range partitions {
		messages = append(messages, fmt.Sprintf("Partition %q is already claimed by WorkloadMixing %q", partition, owners[partition].Name))
	}

	log.FromContext(ctx).V(1).Info("WorkloadMixing has partition conflict",
		"slurmController", wm.Spec.ControllerRef.Name,
		"conflicts", len(partitions))

	return &ValidationFailure{
		Reason:  ReasonPartitionConflict,
		Message: strings.Join(messages, "; "),
	}, nil
}

// Watch returns the watch configuration for sibling WorkloadMixing resources.
func (PartitionConflictRule) Watch() *RuleWatch {
	return &RuleWatch{
		Object: &k8sbridgev1alpha1.WorkloadMixing{},
		Opts:   []builder.WatchesOption{builder.WithPredicates(SpecOrExistencePredicate())},
		Matches: func(eventObj client.Object, wm *k8sbridgev1alpha1.WorkloadMixing) bool {
			eventWM, ok := eventObj.(*k8sbridgev1alpha1.WorkloadMixing)
			if !ok || eventWM.Spec.ControllerRef.Name == "" {
				return false
			}
			return wm.Namespace == eventWM.Namespace &&
				wm.Name != eventWM.Name &&
				wm.Spec.ControllerRef.Name == eventWM.Spec.ControllerRef.Name
		},
	}
}

// hasPrecedence reports whether a takes partition ownership precedence over b (earlier CreationTimestamp, then lexicographical Name).
func hasPrecedence(a, b *k8sbridgev1alpha1.WorkloadMixing) bool {
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}
