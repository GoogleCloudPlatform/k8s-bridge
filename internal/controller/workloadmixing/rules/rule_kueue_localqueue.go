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
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	k8sbridgev1alpha1 "github.com/GoogleCloudPlatform/k8s-bridge/api/v1alpha1"
	"github.com/GoogleCloudPlatform/k8s-bridge/internal/utils/refresolver"
)

// ReasonLocalQueueNotFound indicates one or more referenced Kueue LocalQueue resources do not exist or are terminating.
const ReasonLocalQueueNotFound = "LocalQueueNotFound"

const localQueueStateNotFound = "not found"

// LocalQueueRule validates that every Kueue LocalQueue referenced by a WorkloadMixing exists and is not terminating.
type LocalQueueRule struct{}

// Validate checks whether all referenced LocalQueues exist and are not terminating in the WorkloadMixing namespace.
func (LocalQueueRule) Validate(ctx context.Context, reader client.Reader, wm *k8sbridgev1alpha1.WorkloadMixing) (*ValidationFailure, error) {
	if len(wm.Spec.PartitionsMapping) == 0 {
		return nil, nil
	}

	queueOrder := make([]string, 0, len(wm.Spec.PartitionsMapping))
	queuePartitions := make(map[string][]string, len(wm.Spec.PartitionsMapping))
	for _, pm := range wm.Spec.PartitionsMapping {
		if _, seen := queuePartitions[pm.LocalQueue]; !seen {
			queueOrder = append(queueOrder, pm.LocalQueue)
		}
		queuePartitions[pm.LocalQueue] = append(queuePartitions[pm.LocalQueue], pm.Partition)
	}

	logger := log.FromContext(ctx)
	resolver := refresolver.New(reader)
	messages := make([]string, 0, len(queueOrder))

	for _, queueName := range queueOrder {
		partitions := queuePartitions[queueName]
		if queueName == "" {
			messages = append(messages, formatLocalQueueFailure(queueName, localQueueStateNotFound, partitions))
			continue
		}

		lqKey := types.NamespacedName{Namespace: wm.Namespace, Name: queueName}
		lqMeta, err := resolver.GetLocalQueueMeta(ctx, wm.Namespace, queueName)
		if err != nil {
			if apierrors.IsNotFound(err) {
				logger.V(1).Info("Referenced LocalQueue not found", "localQueue", lqKey)
				messages = append(messages, formatLocalQueueFailure(queueName, localQueueStateNotFound, partitions))
				continue
			}
			return nil, err
		}

		if !lqMeta.DeletionTimestamp.IsZero() {
			logger.V(1).Info("Referenced LocalQueue is terminating", "localQueue", lqKey)
			messages = append(messages, formatLocalQueueFailure(queueName, "is being deleted", partitions))
		}
	}

	if len(messages) == 0 {
		return nil, nil
	}

	return &ValidationFailure{
		Reason:  ReasonLocalQueueNotFound,
		Message: strings.Join(messages, "; "),
	}, nil
}

// Watch returns the metadata-only watch configuration for Kueue LocalQueue resources.
func (LocalQueueRule) Watch() *RuleWatch {
	return &RuleWatch{
		Object: refresolver.NewLocalQueueMeta(),
		Opts:   []builder.WatchesOption{builder.OnlyMetadata, builder.WithPredicates(ExistencePredicate())},
		Matches: func(eventObj client.Object, wm *k8sbridgev1alpha1.WorkloadMixing) bool {
			queueName := eventObj.GetName()
			if queueName == "" || wm.Namespace != eventObj.GetNamespace() {
				return false
			}
			for _, pm := range wm.Spec.PartitionsMapping {
				if pm.LocalQueue == queueName {
					return true
				}
			}
			return false
		},
	}
}

func formatLocalQueueFailure(queueName, state string, partitions []string) string {
	if len(partitions) == 1 {
		return fmt.Sprintf("LocalQueue %q %s (partition: %q)", queueName, state, partitions[0])
	}
	quoted := make([]string, len(partitions))
	for i, p := range partitions {
		quoted[i] = fmt.Sprintf("%q", p)
	}
	return fmt.Sprintf("LocalQueue %q %s (partitions: %s)", queueName, state, strings.Join(quoted, ", "))
}
