---
title: "WorkerPool Autoscaling"
linkTitle: "WorkerPool Autoscaling"
weight: 8
estimated_time: "10 mins"
card_icon: "fa-solid fa-arrow-up-right-dots"
description: >
  Grow a WorkerPool with a HorizontalPodAutoscaler when actors find no worker with room, on kind.
---

# WorkerPool Autoscaling Demo

This demo grows a `WorkerPool` with a HorizontalPodAutoscaler (HPA). The pool starts with one worker, and each worker has room for one actor. When a second actor resumes, it finds no room. ate-api-server then recommends 2 workers, and the HPA grows the pool.

See [WorkerPool autoscaling](../../docs/guides/workerpool-autoscaling.md) for how it works.

The demo works only on kind. The HPA reads the recommendation through prometheus-adapter, which reads the kind Prometheus. The default install does not include prometheus-adapter.

## Prerequisites

- A kind cluster with Agent Substrate installed as in the [Quickstart](../../README.md#quickstart-development), with `ATE_INSTALL_KIND=true` and the `WorkerPoolAutoscaling` preview gate. To set the gate, export `ATE_PREVIEW=WorkerPoolAutoscaling` before you install. See [Preview Gates](../../docs/reference/preview-gates.md).
- A snapshot location set at install (`SNAPSHOT_LOCATION`). The demo stores its snapshots there.

## How to Run on Agent Substrate

### 1. Install prometheus-adapter

```bash
kubectl apply -f demos/autoscaling/prometheus-adapter.yaml
kubectl -n otel-system rollout status deployment/prometheus-adapter
```

prometheus-adapter serves `ate_workerpool_recommended_workers` as an External metric, with the maximum across the ate-api-server replicas.

### 2. Build and Deploy

```bash
go run ./cmd/ate-setup deploy demo autoscaling
```

This command:
- Builds the `counter` workload image with `ko`.
- Creates the `ate-demo-autoscaling` namespace, the `autoscaling` `WorkerPool` with 1 replica and `spec.autoscaling.maxReplicas: 3`, and its HPA (from `autoscaling.yaml.tmpl`).
- Creates the `ate-demo-autoscaling` atespace and the `autoscaling` actor template in it (`autoscaling-template.yaml.tmpl`).
- Waits until the pool is rolled out and the golden snapshot of the template is built.

### 3. Create two actors

```bash
# Install the CLI as a kubectl plugin if not already installed
go install ./cmd/kubectl-ate

kubectl ate create actor a1 --atespace ate-demo-autoscaling --template autoscaling
kubectl ate create actor a2 --atespace ate-demo-autoscaling --template autoscaling

kubectl ate proxy actor a1 8001:80 -a ate-demo-autoscaling &
kubectl ate proxy actor a2 8002:80 -a ate-demo-autoscaling &
```

## How to Use

### A. Fill the only worker

```bash
curl -s http://localhost:8001
```

`a1` resumes on the only worker.

### B. Resume a second actor

In a second terminal, watch the HPA and the pool:

```bash
kubectl -n ate-demo-autoscaling get hpa,workerpool -w
```

Send requests to `a2` until one succeeds:

```bash
until curl -sf http://localhost:8002; do sleep 5; done
```

Each request fails while the pool has no room. The router holds each request for 5s, then returns `503`. Each failed resume records `a2` as waiting. The HPA target goes to 2, the pool grows to 2 replicas, and the next request resumes `a2` on the new worker. Prometheus scrapes each 15s and the HPA syncs each 15s, so the pool grows after some retries.

### C. Read the recommendation

```bash
kubectl get --raw "/apis/external.metrics.k8s.io/v1beta1/namespaces/ate-demo-autoscaling/ate_workerpool_recommended_workers?labelSelector=ate_workerpool_name%3Dautoscaling"
```

The HPA keeps scale-down off (`behavior.scaleDown.selectPolicy: Disabled`), so the pool stays at 2 workers. See [Scale-down](../../docs/guides/workerpool-autoscaling.md#scale-down) before you turn it on.

## How to Uninstall

```bash
go run ./cmd/ate-setup delete demo autoscaling
kubectl delete -f demos/autoscaling/prometheus-adapter.yaml
```
