---
title: "WorkerPool Autoscaling"
linkTitle: "WorkerPool Autoscaling"
weight: 19
description: >
  Grow a WorkerPool with a HorizontalPodAutoscaler when actors find no worker with room.
---

# WorkerPool autoscaling

A WorkerPool can grow when a resume finds no worker with room. ate-api-server records each actor that waits. Each ate-api-server replica calculates how many workers each autoscaled pool needs. It places the actors that wait with the fit code of the scheduler, and it exports the result as the gauge `ate.workerpool.recommended_workers` (see the [metrics table](observability.md#2-metrics)).

ate-api-server gives advice only. You write one HorizontalPodAutoscaler (HPA) for each pool. The HPA reads the recommendation as an External metric and writes the WorkerPool `spec.replicas`. The WorkerPool controller and its Deployment create the pods.

## Requirements

- Start ate-api-server with the `WorkerPoolAutoscaling` [preview gate](../reference/preview-gates.md). Without the gate, ate-api-server ignores `spec.autoscaling`.
- Set `spec.autoscaling` on the WorkerPool. `maxReplicas` is required. `minReplicas` is 1 or more, and defaults to 1. A new worker is a copy of a registered worker of the pool, so a pool with no workers cannot grow.
- Give the HPA the same `minReplicas` and `maxReplicas` as the WorkerPool. ate-api-server does not read the HPA. If the HPA `maxReplicas` is smaller, the actors that wait do not go to another pool.
- Set `target` to `AverageValue: 1`. The HPA then sets the size to the metric value, rounded up.
- Take the maximum across the ate-api-server replicas. Each replica exports the metric, and the HPA adds the values that it gets.
- Set `behavior.scaleUp.tolerance: 0`. With the default of 10%, the HPA ignores a recommendation of 21 for a pool of 20. The field needs the `HPAConfigurableTolerance` feature gate. Without the gate, the API server drops the field.

A pool without `spec.autoscaling` keeps `spec.replicas` and gets no recommendation. Its free room still takes actors that wait. The actors that need more room go to an autoscaled pool that can host them.

## kind

The default install does not serve External metrics. The [autoscaling demo](../../demos/autoscaling/README.md) installs prometheus-adapter in `otel-system`. It serves `ate_workerpool_recommended_workers` from the kind Prometheus, with the maximum across replicas. The HPA selects the pool by name. The adapter takes the namespace from the namespace of the HPA.

```yaml
apiVersion: ate.dev/v1
kind: WorkerPool
metadata:
  name: counter
  namespace: ate-demo-counter
spec:
  replicas: 1
  autoscaling:
    minReplicas: 1
    maxReplicas: 10
  # ...
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: counter
  namespace: ate-demo-counter
spec:
  scaleTargetRef:
    apiVersion: ate.dev/v1
    kind: WorkerPool
    name: counter
  minReplicas: 1
  maxReplicas: 10
  metrics:
  - type: External
    external:
      metric:
        name: ate_workerpool_recommended_workers
        selector:
          matchLabels:
            ate_workerpool_name: counter
      target:
        type: AverageValue
        averageValue: "1"
  behavior:
    scaleUp:
      tolerance: 0
    scaleDown:
      selectPolicy: Disabled
```

Read the value that the HPA gets:

```
kubectl get --raw "/apis/external.metrics.k8s.io/v1beta1/namespaces/ate-demo-counter/ate_workerpool_recommended_workers?labelSelector=ate_workerpool_name%3Dcounter"
```

## GKE

On GKE, ate-api-server sends the gauge to Cloud Monitoring over OTLP. An `AutoscalingMetric` reads it with PromQL. The `AutoscalingMetric`, the HPA, and the WorkerPool must be in the same namespace. The query must filter on `location` and `cluster`, because Cloud Monitoring holds the metrics of all the clusters of the project, and a cluster name is unique only in one location.

```yaml
apiVersion: autoscaling.gke.io/v1beta1
kind: AutoscalingMetric
metadata:
  name: counter
  namespace: ate-demo-counter
spec:
  metrics:
  - promql:
      name: recommended_workers
      type: External
      query: max({"ate.workerpool.recommended_workers", location="LOCATION", cluster="CLUSTER", "ate.workerpool.namespace"="ate-demo-counter", "ate.workerpool.name"="counter"})
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: counter
  namespace: ate-demo-counter
spec:
  scaleTargetRef:
    apiVersion: ate.dev/v1
    kind: WorkerPool
    name: counter
  minReplicas: 2
  maxReplicas: 50
  metrics:
  - type: External
    external:
      metric:
        name: autoscaling.gke.io|counter|recommended_workers
      target:
        type: AverageValue
        averageValue: "1"
  behavior:
    scaleUp:
      tolerance: 0
    scaleDown:
      selectPolicy: Disabled
```

ate-api-server exports its metrics each 60s by default, and Cloud Monitoring adds its own delay. This delay adds to the time of a scale-up. GKE supports a maximum of 100 `AutoscalingMetric` metrics for each cluster, so you can autoscale a maximum of 100 pools.

## Scale-up

1. A resume finds no worker with room and returns `RESOURCE_EXHAUSTED`. The ate-api-server replica records the actor in PostgreSQL. The record stops counting when the actor gets a worker. It also stops counting about 0.5s after the actor resumes, suspends, or is deleted. If the actor does not resume, the record expires 2 minutes after the last resume of the actor that found no room.
2. Each 2s, each replica places the actors that wait on the workers of the pools that can host them. A pod that `spec.replicas` asks for and that has not registered yet counts as an empty worker, so the actors that wait go on it. When no worker has room, the replica adds a worker to the autoscaled pool where the most of the actors that wait fit together.
3. The HPA reads the new value and sets `spec.replicas`.
4. The new worker registers, and the next retry of the actor binds to it.

The router retries a resume for 5s by default (`--parked-request-budget`). If the new worker is not ready in that time, the request fails, and the client must try again.

`ate.autoscaler.waiting_actors` counts the actors that wait. `ate.autoscaler.unplaced_actors` counts the actors that no pool has room for, even at `maxReplicas`.

## Scale-down

The examples above keep scale-down off with `behavior.scaleDown.selectPolicy: Disabled`. To turn it on, remove `selectPolicy`. The recommendation drops when a worker holds no actors. The HPA then uses the highest recommendation of its window, 300s by default, and makes the pool smaller.

The ReplicaSet of the pool selects the pods to delete. It does not prefer the pods with the fewest actors, so it can delete a busy worker. Each actor on that pod gets `SIGTERM` and 30 minutes to be suspended. An actor that is not suspended by then becomes `CRASHED` and loses its work since its last snapshot. See [Eviction](../reference/api-guide.md#eviction) for what an actor needs to keep its state.

Limit the damage:

- Set `minReplicas` to the smallest pool that you accept.
- Set a slow rate, for example one pod each 5 minutes:

```yaml
  behavior:
    scaleDown:
      policies:
      - type: Pods
        value: 1
        periodSeconds: 300
```

A DRAINING worker does not count in the recommendation, even when it holds actors. The pool keeps no room for those actors. When one of them resumes and finds no worker with room, it waits like any other actor.

## Limits

- A pod that stays Pending, that never becomes Ready, or whose worker stays UNAVAILABLE, counts as room for the actors that wait. The actors that wait go on it, so the pool does not grow.
- A pool with no ACTIVE or UNAVAILABLE worker gets no recommendation, and the HPA keeps its size. This includes the rollout of a pool of one worker, until the new pod registers.
- The recommendation does not reserve a new worker for the actor that caused it. Small actors can fill it first. Then the pool grows again.
- An actor that is larger than each worker it can use gets `FAILED_PRECONDITION`. No count of workers helps, so it is not recorded.
