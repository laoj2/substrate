// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package autoscaler recommends the size of each autoscaled WorkerPool from the
// actors that wait for a worker with room.
package autoscaler

import (
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/proto/autoscalerpb"
	"k8s.io/apimachinery/pkg/labels"
)

// fromProto returns the scheduling constraints of a stored waiting actor.
func fromProto(a *autoscalerpb.WaitingActor) scheduling.Constraints {
	c := scheduling.Constraints{
		SandboxClass:    a.GetSandboxClass(),
		SnapshotRuntime: hardware.NewRequirement(a.GetSnapshotRuntime()),
		// ResumeActor accepts ROOTFS for each actor it records, which has no
		// node or detaches from its node.
		MinFidelity:          ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		RequiredCapabilities: scheduling.NewCapabilityRequirement(a.GetRequiredCapabilities()),
		ActorSelector:        labels.SelectorFromSet(labels.Set(a.GetActorMatchLabels())),
		Limits:               a.GetLimits(),
	}
	// An empty selector matches each worker, as a nil one does.
	if m := a.GetTemplateMatchLabels(); len(m) > 0 {
		c.TemplateSelector = labels.SelectorFromSet(labels.Set(m))
	}
	return c
}
