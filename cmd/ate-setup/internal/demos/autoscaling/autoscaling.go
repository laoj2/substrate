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

// Package autoscaling installs the autoscaling demo, which grows a WorkerPool
// with a HorizontalPodAutoscaler.
package autoscaling

import (
	"go.ate.dev/substrate/cmd/ate-setup/internal/demos"
	"go.ate.dev/substrate/cmd/ate-setup/internal/steps"
	"go.ate.dev/substrate/internal/resources"
)

// namespace is the pool's k8s namespace and the atespace of the demo's
// ActorTemplate.
const namespace = "ate-demo-autoscaling"

func init() {
	demos.Register(&demos.Substrate{
		DemoName:           "demo-autoscaling",
		Short:              "WorkerPool autoscaling with a HorizontalPodAutoscaler (kind only)",
		WorkerPoolManifest: "demos/autoscaling/autoscaling.yaml.tmpl",
		Deployments:        []steps.TemplateRef{{Atespace: namespace, Name: "autoscaling"}},
		Templates: []demos.SubstrateTemplate{{
			Manifest: "demos/autoscaling/autoscaling-template.yaml.tmpl",
			Ref:      resources.ActorTemplateRef{Atespace: namespace, Name: "autoscaling"},
		}},
	})
}
