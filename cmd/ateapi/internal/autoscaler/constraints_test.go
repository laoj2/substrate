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

package autoscaler

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/scheduling"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/proto/autoscalerpb"
	"google.golang.org/protobuf/testing/protocmp"
	"k8s.io/apimachinery/pkg/labels"
)

func compat(version string) *ateapi.VersionedSandboxCompat {
	return &ateapi.VersionedSandboxCompat{
		SchemaVersion: "v1",
		Attributes:    []*ateapi.AttributeEntry{{Key: "architecture", Value: "amd64"}, {Key: "sandbox_bundle_hash", Value: version}},
	}
}

// testWorker is a registered worker of class with label pool=pool. Its
// default runtime is "new". It can also restore snapshots of "old", which
// has a larger memory overhead.
func testWorker(class, pool string) *ateapi.Worker {
	return &ateapi.Worker{
		Labels: map[string]string{"pool": pool},
		Status: &ateapi.WorkerStatus{
			State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
			RegisteredEpoch: 1,
			Capacity:        &ateapi.WorkerResources{Actors: 10, CpuMillicores: 4000, MemoryBytes: 8 << 30},
			SandboxClasses: []*ateapi.WorkerSandboxClass{{
				SandboxClass:   class,
				DefaultRuntime: &ateapi.WorkerSandboxRuntime{Version: compat("new"), ActorOverhead: &ateapi.RuntimeOverhead{MemoryBytes: 100 << 20}},
				RestorableRuntimes: []*ateapi.WorkerSandboxRuntime{
					{Version: compat("old"), ActorOverhead: &ateapi.RuntimeOverhead{MemoryBytes: 1 << 30}},
				},
			}},
		},
	}
}

// TestFromProto checks that the scheduler treats the stored constraints the
// same as the constraints that ResumeActor schedules with.
func TestFromProto(t *testing.T) {
	capable := testWorker("gvisor", "a")
	capable.Status.SandboxClasses[0].DeclaredCapabilities = &ateapi.WorkerCapabilities{Supported: []string{"cap-a"}}
	workers := []*ateapi.Worker{
		testWorker("gvisor", "a"),
		testWorker("gvisor", "b"),
		testWorker("microvm", "a"),
		capable,
	}
	oldRuntime := &ateapi.ActorSandboxRuntime{SandboxClass: "gvisor", Version: compat("old")}
	otherRuntime := &ateapi.ActorSandboxRuntime{SandboxClass: "gvisor", Version: compat("other")}

	tests := []struct {
		name        string
		stored      *autoscalerpb.WaitingActor
		constraints scheduling.Constraints
	}{
		{
			name: "snapshot runtime",
			stored: &autoscalerpb.WaitingActor{
				SandboxClass:    "gvisor",
				SnapshotRuntime: oldRuntime,
				Limits:          &ateapi.Resources{CpuMillicores: 1000, MemoryBytes: 6 << 30},
			},
			constraints: scheduling.Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(oldRuntime),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				ActorSelector:   labels.SelectorFromSet(nil),
				Limits:          &ateapi.Resources{CpuMillicores: 1000, MemoryBytes: 6 << 30},
			},
		},
		{
			name: "runtime no worker restores: accepts ROOTFS",
			stored: &autoscalerpb.WaitingActor{
				SandboxClass:    "gvisor",
				SnapshotRuntime: otherRuntime,
				Limits:          &ateapi.Resources{CpuMillicores: 1000},
			},
			constraints: scheduling.Constraints{
				SandboxClass:    "gvisor",
				SnapshotRuntime: hardware.NewRequirement(otherRuntime),
				MinFidelity:     ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
				ActorSelector:   labels.SelectorFromSet(nil),
				Limits:          &ateapi.Resources{CpuMillicores: 1000},
			},
		},
		{
			name: "required capabilities",
			stored: &autoscalerpb.WaitingActor{
				SandboxClass:         "gvisor",
				RequiredCapabilities: []string{"cap-a"},
			},
			constraints: scheduling.Constraints{
				SandboxClass:         "gvisor",
				RequiredCapabilities: scheduling.NewCapabilityRequirement([]string{"cap-a"}),
				ActorSelector:        labels.SelectorFromSet(nil),
			},
		},
		{
			name: "no runtime",
			stored: &autoscalerpb.WaitingActor{
				Limits: &ateapi.Resources{CpuMillicores: 1000, MemoryBytes: 7 << 30},
			},
			constraints: scheduling.Constraints{
				ActorSelector: labels.SelectorFromSet(nil),
				Limits:        &ateapi.Resources{CpuMillicores: 1000, MemoryBytes: 7 << 30},
			},
		},
		{
			name: "template and actor selectors",
			stored: &autoscalerpb.WaitingActor{
				TemplateMatchLabels: map[string]string{"pool": "a"},
				ActorMatchLabels:    map[string]string{"pool": "a"},
				Limits:              &ateapi.Resources{CpuMillicores: 1000},
			},
			constraints: scheduling.Constraints{
				TemplateSelector: labels.SelectorFromSet(labels.Set{"pool": "a"}),
				ActorSelector:    labels.SelectorFromSet(labels.Set{"pool": "a"}),
				Limits:           &ateapi.Resources{CpuMillicores: 1000},
			},
		},
		{
			name: "template selector with no labels",
			stored: &autoscalerpb.WaitingActor{
				TemplateMatchLabels: map[string]string{},
				ActorMatchLabels:    map[string]string{"pool": "b"},
			},
			constraints: scheduling.Constraints{
				TemplateSelector: labels.SelectorFromSet(nil),
				ActorSelector:    labels.SelectorFromSet(labels.Set{"pool": "b"}),
			},
		},
	}
	s := scheduling.New(nil)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := fromProto(tc.stored)
			for i, w := range workers {
				if want, got := s.Applies(w, tc.constraints), s.Applies(w, got); got != want {
					t.Errorf("worker %d: Applies() = %v from the stored actor, want %v", i, got, want)
				}
				if want, got := s.HasRoom(w, tc.constraints), s.HasRoom(w, got); got != want {
					t.Errorf("worker %d: HasRoom() = %v from the stored actor, want %v", i, got, want)
				}
				want, wantOK := scheduling.Booking(w, tc.constraints)
				booking, ok := scheduling.Booking(w, got)
				if ok != wantOK {
					t.Errorf("worker %d: Booking() ok = %v from the stored actor, want %v", i, ok, wantOK)
				}
				if diff := cmp.Diff(want, booking, protocmp.Transform()); diff != "" {
					t.Errorf("worker %d: Booking() mismatch from the stored actor (-want +got):\n%s", i, diff)
				}
			}
		})
	}
}
