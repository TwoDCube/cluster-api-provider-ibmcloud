/*
Copyright 2026 The Kubernetes Authors.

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

package v1alpha1_test

import (
	"strings"
	"testing"

	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	infrav1 "sigs.k8s.io/cluster-api-provider-ibmcloud/api/managed/v1alpha1"
)

// The rollout strategy's CEL rules run in the real API server (envtest installs the generated CRD), so these tests also
// prove that the int-or-string rules compile and stay within the CEL cost budget: a cost or schema problem would fail
// the CRD installation and every test of the package.

const (
	bothZeroMessage       = "maxSurge and maxUnavailable cannot both be 0"
	maxSurgeRangeMessage  = "maxSurge must be an integer from 0 to 500 or a percentage from 0% to 999%"
	maxUnavailableMessage = "maxUnavailable must be an integer from 0 to 500 or a percentage from 0% to 100%"
)

// intOrString returns an int-or-string for a test: an integer value when s parses as one, else the string.
func intOrString(s string) *intstr.IntOrString {
	v := intstr.Parse(s)
	return &v
}

// rollingUpdate returns a strategy with the given maxSurge and maxUnavailable; "" leaves a field omitted.
func rollingUpdate(maxSurge, maxUnavailable string) infrav1.PoolRolloutStrategy {
	var ru infrav1.PoolRolloutStrategyRollingUpdate
	if maxSurge != "" {
		ru.MaxSurge = intOrString(maxSurge)
	}
	if maxUnavailable != "" {
		ru.MaxUnavailable = intOrString(maxUnavailable)
	}
	return infrav1.PoolRolloutStrategy{RollingUpdate: ru}
}

// TestIBMCloudManagedMachinePoolRolloutStrategyValidation covers spec.rollout.strategy: the MachineDeployment shape,
// the integer and percentage forms and their bounds, Deployment's "both cannot be 0" rule with the omitted fields read as
// MachineDeployment's defaults (maxSurge 1, maxUnavailable 0), and the enum of type.
func TestIBMCloudManagedMachinePoolRolloutStrategyValidation(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmmp-strategy")

	testCases := []struct {
		name     string
		strategy func() infrav1.PoolRolloutStrategy
		wantErr  string
	}{
		{name: "type_only_accepted", strategy: func() infrav1.PoolRolloutStrategy {
			return infrav1.PoolRolloutStrategy{Type: infrav1.PoolRolloutStrategyTypeRollingUpdate}
		}},
		{name: "max_unavailable_0_alone_accepted_max_surge_defaults_to_1", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("", "0")
		}},
		{name: "in_place_one_at_a_time_accepted", strategy: func() infrav1.PoolRolloutStrategy { return rollingUpdate("0", "1") }},
		{name: "percent_zero_surge_with_percent_unavailable_accepted", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("0%", "10%")
		}},
		{name: "max_surge_150_percent_accepted", strategy: func() infrav1.PoolRolloutStrategy { return rollingUpdate("150%", "") }},
		{name: "max_surge_999_percent_accepted", strategy: func() infrav1.PoolRolloutStrategy { return rollingUpdate("999%", "") }},
		{name: "max_surge_500_accepted", strategy: func() infrav1.PoolRolloutStrategy { return rollingUpdate("500", "") }},
		{name: "max_unavailable_100_percent_accepted", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("0", "100%")
		}},
		{name: "max_unavailable_leading_zeros_accepted", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("", "007%")
		}},
		{name: "empty_strategy_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return infrav1.PoolRolloutStrategy{}
		}, wantErr: "spec.rollout.strategy"},
		{name: "empty_rolling_update_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return infrav1.PoolRolloutStrategy{Type: infrav1.PoolRolloutStrategyTypeRollingUpdate}
		}, wantErr: "spec.rollout.strategy.rollingUpdate"},
		{name: "recreate_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return infrav1.PoolRolloutStrategy{Type: "Recreate"}
		}, wantErr: `Unsupported value: "Recreate"`},
		{name: "on_delete_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return infrav1.PoolRolloutStrategy{Type: "OnDelete"}
		}, wantErr: `Unsupported value: "OnDelete"`},
		{name: "both_zero_rejected", strategy: func() infrav1.PoolRolloutStrategy { return rollingUpdate("0", "0") }, wantErr: bothZeroMessage},
		{name: "both_zero_percent_rejected", strategy: func() infrav1.PoolRolloutStrategy { return rollingUpdate("0%", "0%") }, wantErr: bothZeroMessage},
		{name: "double_zero_percent_and_zero_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("00%", "0")
		}, wantErr: bothZeroMessage},
		{name: "max_surge_zero_with_max_unavailable_omitted_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("0", "")
		}, wantErr: bothZeroMessage},
		{name: "negative_max_surge_rejected", strategy: func() infrav1.PoolRolloutStrategy { return rollingUpdate("-1", "") }, wantErr: maxSurgeRangeMessage},
		{name: "max_surge_501_rejected", strategy: func() infrav1.PoolRolloutStrategy { return rollingUpdate("501", "") }, wantErr: maxSurgeRangeMessage},
		{name: "max_surge_12345_rejected_by_the_rule", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("12345", "")
		}, wantErr: maxSurgeRangeMessage},
		{name: "max_surge_1000_percent_rejected_by_max_length", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("1000%", "")
		}, wantErr: "may not be more than 4 bytes"},
		{name: "max_unavailable_1000_percent_rejected_by_max_length", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("", "1000%")
		}, wantErr: "may not be more than 4 bytes"},
		{name: "max_surge_digit_string_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return infrav1.PoolRolloutStrategy{RollingUpdate: infrav1.PoolRolloutStrategyRollingUpdate{
				MaxSurge: ptr.To(intstr.FromString("5"))}}
		}, wantErr: maxSurgeRangeMessage},
		{name: "max_surge_letter_percent_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("a%", "")
		}, wantErr: maxSurgeRangeMessage},
		{name: "max_unavailable_101_percent_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("", "101%")
		}, wantErr: maxUnavailableMessage},
		{name: "max_unavailable_501_rejected", strategy: func() infrav1.PoolRolloutStrategy {
			return rollingUpdate("", "501")
		}, wantErr: maxUnavailableMessage},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			obj := newIBMCloudManagedMachinePool(namespace)
			obj.Spec.Rollout.Strategy = tc.strategy()
			switch tc.name {
			case "empty_strategy_rejected":
				// omitzero drops an empty struct before it reaches the API server; send the empty object explicitly, as a
				// YAML manifest with `strategy: {}` would.
				g.Expect(createWithEmpty(obj, "spec", "rollout", "strategy")).To(MatchError(ContainSubstring(tc.wantErr)))
				return
			case "empty_rolling_update_rejected":
				// The same for `rollingUpdate: {}`, which its MinProperties=1 rejects.
				err := createWithEmpty(obj, "spec", "rollout", "strategy", "rollingUpdate")
				g.Expect(err).To(MatchError(ContainSubstring(tc.wantErr)))
				g.Expect(err).To(MatchError(ContainSubstring("should have at least 1 properties")))
				return
			}
			expectAPIResult(g, testEnv.Create(ctx, obj), tc.wantErr)
		})
	}
}

// createWithEmpty creates obj with the field at path sent as an empty object, which the typed client cannot send because
// the field is omitzero; kubectl apply of a manifest with `strategy: {}` or `rollingUpdate: {}` sends it so.
//
// Parameters:
//   - obj is the pool to create.
//   - path is the field's path, for example "spec", "rollout", "strategy".
func createWithEmpty(obj *infrav1.IBMCloudManagedMachinePool, path ...string) error {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return err
	}
	u := &unstructured.Unstructured{Object: content}
	u.SetAPIVersion(infrav1.GroupVersion.String())
	u.SetKind("IBMCloudManagedMachinePool")
	if err := unstructured.SetNestedMap(u.Object, map[string]any{}, path...); err != nil {
		return err
	}
	return testEnv.Create(ctx, u)
}

// TestIBMCloudManagedMachinePoolRolloutStrategyUpdate covers that every strategy field is mutable, and that an update to
// both 0 is rejected as on create.
func TestIBMCloudManagedMachinePoolRolloutStrategyUpdate(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmmp-strategy-update")

	testCases := []struct {
		name    string
		initial infrav1.PoolRolloutStrategy
		update  infrav1.PoolRolloutStrategy
		wantErr string
	}{
		{name: "surge_to_in_place_allowed", initial: rollingUpdate("1", ""), update: rollingUpdate("0", "1")},
		{name: "in_place_to_surge_allowed", initial: rollingUpdate("0", "2"), update: rollingUpdate("2", "50%")},
		{name: "strategy_set_after_creation_allowed", update: rollingUpdate("25%", "")},
		{name: "update_to_both_zero_rejected", initial: rollingUpdate("1", "1"), update: rollingUpdate("0", "0"), wantErr: bothZeroMessage},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			obj := newIBMCloudManagedMachinePool(namespace)
			obj.Spec.Rollout.Strategy = tc.initial
			g.Expect(testEnv.Create(ctx, obj)).To(Succeed())
			obj.Spec.Rollout.Strategy = tc.update
			expectAPIResult(g, testEnv.Update(ctx, obj), tc.wantErr)
		})
	}
}

// TestIBMCloudManagedMachinePoolRolloutStatusValidation covers status.rollout and the surge record of status.disruption:
// zero counts survive the round trip, a Surge may have no workerIDs while every other operation must, and the hold's
// inputsHash is a lower-case hex SHA-256.
func TestIBMCloudManagedMachinePoolRolloutStatusValidation(t *testing.T) {
	namespace := newTestNamespace(t, "ibmcmmp-rollout-status")
	now := metav1.Now()
	hash := strings.Repeat("ab", 32)

	testCases := []struct {
		name    string
		status  infrav1.IBMCloudManagedMachinePoolStatus
		wantErr string
		stored  func(g *WithT, stored infrav1.IBMCloudManagedMachinePoolStatus)
	}{
		{
			name: "rollout_counts_accepted",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Rollout: infrav1.PoolRolloutStatus{
				MaxSurgePerZone: ptr.To[int32](1), MaxUnavailable: ptr.To[int32](0), DueWorkers: ptr.To[int32](0),
				SurgeWorkers: ptr.To[int32](0), RemovedWorkers: ptr.To[int32](0),
				SurgeHold: infrav1.PoolSurgeHold{Reason: infrav1.PoolSurgeHoldSurgeRefused, Attempts: 2, LastAttemptTime: now,
					RetryTime: now, InputsHash: hash},
			}},
			stored: func(g *WithT, stored infrav1.IBMCloudManagedMachinePoolStatus) {
				// The zero of maxUnavailable is what an omitted field resolves to, and users read it before a rollout.
				g.Expect(stored.Rollout.MaxUnavailable).To(HaveValue(BeZero()))
				g.Expect(stored.Rollout.DueWorkers).To(HaveValue(BeZero()))
				g.Expect(stored.Rollout.SurgeHold.InputsHash).To(Equal(hash))
			},
		},
		{
			name: "surge_without_worker_ids_accepted",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationSurge, Phase: infrav1.WorkerDisruptionPhaseWaitingForRemoval,
				Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "kube-w-1",
					ResizeRequestTime: now, ResizeRequests: 1},
			}},
			stored: func(g *WithT, stored infrav1.IBMCloudManagedMachinePoolStatus) {
				// A field missing from the CRD schema would be pruned without an error, and a restart would then lose the
				// cycle's base and grow the pool again.
				g.Expect(stored.Disruption.Surge.BaseSizePerZone).To(Equal(int32(2)))
				g.Expect(stored.Disruption.Surge.NewestWorkerBefore).To(Equal("kube-w-1"))
				g.Expect(stored.Disruption.Surge.ResizeRequests).To(Equal(int32(1)))
			},
		},
		{
			name: "surging_phase_accepted",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationSurge, Phase: infrav1.WorkerDisruptionPhaseSurging,
				WorkerIDs: []string{"kube-w-1"},
				Surge:     infrav1.SurgeCycleStatus{BaseSizePerZone: 1, SurgePerZone: 1, NewestWorkerBefore: "kube-w-1"},
			}},
		},
		{
			name: "size_per_zone_before_accepted",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationSurge, Phase: infrav1.WorkerDisruptionPhaseSurging,
				WorkerIDs: []string{"kube-w-1"},
				Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: 3, SizePerZoneBefore: 2, SurgePerZone: 1,
					NewestWorkerBefore: "kube-w-1"},
			}},
			stored: func(g *WithT, stored infrav1.IBMCloudManagedMachinePoolStatus) {
				// A pruned size would make a restarted cycle read a growth of the MachinePool folded into it as a worker
				// the pool lost, and hold its give-back for a worker it does not remove.
				g.Expect(stored.Disruption.Surge.SizePerZoneBefore).To(Equal(int32(2)))
				g.Expect(stored.Disruption.Surge.BaseSizePerZone).To(Equal(int32(3)))
			},
		},
		{
			name: "size_per_zone_before_below_one_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationSurge, Phase: infrav1.WorkerDisruptionPhaseSurging,
				WorkerIDs: []string{"kube-w-1"},
				Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SizePerZoneBefore: -1, SurgePerZone: 1,
					NewestWorkerBefore: "kube-w-1"},
			}},
			wantErr: "status.disruption.surge.sizePerZoneBefore",
		},
		{
			name: "replace_without_worker_ids_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationReplace, Phase: infrav1.WorkerDisruptionPhaseDraining,
			}},
			wantErr: "workerIDs is required for every operation but Surge",
		},
		{
			name: "scale_down_without_worker_ids_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationScaleDown, Phase: infrav1.WorkerDisruptionPhaseDraining,
			}},
			wantErr: "workerIDs is required for every operation but Surge",
		},
		{
			name: "hold_message_and_extra_rounds_accepted",
			status: infrav1.IBMCloudManagedMachinePoolStatus{
				Rollout: infrav1.PoolRolloutStatus{SurgeHold: infrav1.PoolSurgeHold{Reason: infrav1.PoolSurgeHoldSurgeRefused,
					Attempts: 1, LastAttemptTime: now, RetryTime: now, InputsHash: hash, Message: strings.Repeat("m", 512)}},
				Disruption: infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationSurge,
					Phase: infrav1.WorkerDisruptionPhaseWaitingForRemoval,
					Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "kube-w-1",
						ExtraRemovalRounds: 1}},
			},
			stored: func(g *WithT, stored infrav1.IBMCloudManagedMachinePoolStatus) {
				// Pruned fields would drop IBM's answer from the condition and let a cycle run its extra round again.
				g.Expect(stored.Rollout.SurgeHold.Message).To(HaveLen(512))
				g.Expect(stored.Disruption.Surge.ExtraRemovalRounds).To(Equal(int32(1)))
			},
		},
		{
			name: "resize_answer_and_resize_back_count_accepted",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationSurge, Phase: infrav1.WorkerDisruptionPhaseWaitingForRemoval,
				Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "kube-w-1",
					ResizeBackRequests: 4, LastResizeError: strings.Repeat("e", 512), RateLimitRetryTime: now},
			}},
			stored: func(g *WithT, stored infrav1.IBMCloudManagedMachinePoolStatus) {
				// Pruned fields would drop IBM's answer from the condition and restart the resize back's backoff, which
				// would hold the Cluster's disruption token again, with every restart of the controller; a pruned
				// rateLimitRetryTime would send the next resize before IBM's Retry-After.
				g.Expect(stored.Disruption.Surge.ResizeBackRequests).To(Equal(int32(4)))
				g.Expect(stored.Disruption.Surge.LastResizeError).To(HaveLen(512))
				g.Expect(stored.Disruption.Surge.RateLimitRetryTime.Unix()).To(Equal(now.Unix()))
			},
		},
		{
			name: "cycle_numbers_accepted",
			status: infrav1.IBMCloudManagedMachinePoolStatus{
				Rollout: infrav1.PoolRolloutStatus{CompletedCycles: ptr.To[int32](0)},
				Disruption: infrav1.WorkerDisruptionStatus{Operation: infrav1.WorkerDisruptionOperationSurge,
					Phase: infrav1.WorkerDisruptionPhaseSurging, WorkerIDs: []string{"kube-w-1"},
					Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "kube-w-1", Cycle: 1}},
			},
			stored: func(g *WithT, stored infrav1.IBMCloudManagedMachinePoolStatus) {
				// A pruned cycle would renumber the cycle in flight after a restart, and a pruned count would number the
				// next cycle 1 again.
				g.Expect(stored.Rollout.CompletedCycles).To(HaveValue(BeZero()))
				g.Expect(stored.Disruption.Surge.Cycle).To(Equal(int32(1)))
			},
		},
		{
			name: "cycle_below_one_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationSurge, Phase: infrav1.WorkerDisruptionPhaseSurging,
				WorkerIDs: []string{"kube-w-1"},
				Surge:     infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "kube-w-1", Cycle: -1},
			}},
			wantErr: "status.disruption.surge.cycle",
		},
		{
			name:    "completed_cycles_below_zero_rejected",
			status:  infrav1.IBMCloudManagedMachinePoolStatus{Rollout: infrav1.PoolRolloutStatus{CompletedCycles: ptr.To[int32](-1)}},
			wantErr: "status.rollout.completedCycles",
		},
		{
			name: "resize_answer_too_long_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationSurge, Phase: infrav1.WorkerDisruptionPhaseSurging,
				Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "kube-w-1",
					LastResizeError: strings.Repeat("e", 513)},
			}},
			wantErr: "status.disruption.surge.lastResizeError",
		},
		{
			name: "resize_back_count_below_one_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationSurge, Phase: infrav1.WorkerDisruptionPhaseWaitingForRemoval,
				Surge: infrav1.SurgeCycleStatus{BaseSizePerZone: 2, SurgePerZone: 1, NewestWorkerBefore: "kube-w-1",
					ResizeBackRequests: -1},
			}},
			wantErr: "status.disruption.surge.resizeBackRequests",
		},
		{
			name: "hold_message_too_long_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Rollout: infrav1.PoolRolloutStatus{
				SurgeHold: infrav1.PoolSurgeHold{Reason: infrav1.PoolSurgeHoldSurgeRefused, Attempts: 1, LastAttemptTime: now,
					RetryTime: now, InputsHash: hash, Message: strings.Repeat("m", 513)},
			}},
			wantErr: "status.rollout.surgeHold.message",
		},
		{
			name: "delete_pool_without_worker_ids_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationDeletePool, Phase: infrav1.WorkerDisruptionPhaseDraining,
			}},
			wantErr: "workerIDs is required for every operation but Surge",
		},
		{
			name: "surge_record_without_base_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Disruption: infrav1.WorkerDisruptionStatus{
				Operation: infrav1.WorkerDisruptionOperationSurge, Phase: infrav1.WorkerDisruptionPhaseSurging,
				Surge: infrav1.SurgeCycleStatus{SurgePerZone: 1, NewestWorkerBefore: "kube-w-1"},
			}},
			wantErr: "status.disruption.surge.baseSizePerZone: Required value",
		},
		{
			name: "hold_with_short_hash_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Rollout: infrav1.PoolRolloutStatus{
				SurgeHold: infrav1.PoolSurgeHold{Reason: infrav1.PoolSurgeHoldSurgeNotApplied, Attempts: 1, LastAttemptTime: now,
					InputsHash: "abc"},
			}},
			wantErr: "status.rollout.surgeHold.inputsHash",
		},
		{
			name: "hold_with_upper_case_hash_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Rollout: infrav1.PoolRolloutStatus{
				SurgeHold: infrav1.PoolSurgeHold{Reason: infrav1.PoolSurgeHoldSurgeNotApplied, Attempts: 1, LastAttemptTime: now,
					InputsHash: strings.Repeat("AB", 32)},
			}},
			wantErr: "status.rollout.surgeHold.inputsHash",
		},
		{
			name: "hold_reason_not_in_enum_rejected",
			status: infrav1.IBMCloudManagedMachinePoolStatus{Rollout: infrav1.PoolRolloutStatus{
				SurgeHold: infrav1.PoolSurgeHold{Reason: "Quota", Attempts: 1, LastAttemptTime: now, InputsHash: hash},
			}},
			wantErr: `Unsupported value: "Quota"`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			obj := newIBMCloudManagedMachinePool(namespace)
			g.Expect(testEnv.Create(ctx, obj)).To(Succeed())
			obj.Status = tc.status
			expectAPIResult(g, testEnv.Status().Update(ctx, obj), tc.wantErr)
			if tc.wantErr == "" && tc.stored != nil {
				tc.stored(g, obj.Status)
			}
		})
	}
}
