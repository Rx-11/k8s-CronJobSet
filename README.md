# CronJobSet

A Kubernetes operator that runs a [JobSet](https://github.com/kubernetes-sigs/jobset) on a repeating cron schedule — the same way the built-in `CronJob` wraps a `Job`.

CronJobSet introduces a custom resource, `CronJobSet`, that lets you schedule groups of coordinated Jobs (for example, distributed ML training or batch pipelines) using standard cron syntax.

## Features

- Cron-based scheduling with time zone support
- Concurrency policies: `Allow`, `Forbid`, and `Replace`
- Starting deadline handling for missed runs
- Automatic cleanup of old JobSets via configurable history limits
- Suspend/resume support
- Status reporting of active runs and last schedule/success times

## Prerequisites

- A Kubernetes cluster (v1.29+)
- [JobSet](https://github.com/kubernetes-sigs/jobset) installed in the cluster
- `kubectl` configured to talk to your cluster
- Go 1.22+ (to build from source)

## Installation

Install the CRD and RBAC:

```sh
kubectl apply -f config/crd/bases/
kubectl apply -f config/rbac/
```

## Running

Run the controller locally against your current kubecontext:

```sh
go run ./cmd/main.go
```

Available flags:

| Flag | Default | Description |
|------|---------|-------------|
| `--metrics-bind-address` | `:8080` | Address the metrics endpoint binds to. |
| `--health-probe-bind-address` | `:8081` | Address the health probe endpoint binds to. |
| `--leader-elect` | `false` | Enable leader election for running multiple replicas. |

## Usage

Create a `CronJobSet` that runs a JobSet every minute:

```yaml
apiVersion: batch.cronjobset.dev/v1alpha1
kind: CronJobSet
metadata:
  name: example-cronjobset
spec:
  schedule: "* * * * *"
  concurrencyPolicy: Forbid
  successfulJobSetsHistoryLimit: 3
  failedJobSetsHistoryLimit: 1
  jobSetTemplate:
    spec:
      replicatedJobs:
      - name: worker
        replicas: 1
        template:
          spec:
            parallelism: 1
            completions: 1
            template:
              spec:
                restartPolicy: Never
                containers:
                - name: worker
                  image: busybox:1.36
                  command: ["sh", "-c", "echo hello from cronjobset && sleep 5"]
```

Apply it and inspect it:

```sh
kubectl apply -f cronjobset.yaml
kubectl get cronjobsets       # short name: cjs
kubectl get jobsets
```

## Spec reference

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `schedule` | string | — | Cron schedule (required). |
| `timeZone` | string | controller's TZ | IANA time zone name for the schedule. |
| `startingDeadlineSeconds` | int64 | — | Deadline for starting a run if it misses its scheduled time. |
| `concurrencyPolicy` | string | `Allow` | How to handle concurrent runs: `Allow`, `Forbid`, or `Replace`. |
| `suspend` | bool | `false` | Suspend subsequent executions. |
| `jobSetTemplate` | object | — | The JobSet to create on each run (required). |
| `successfulJobSetsHistoryLimit` | int32 | `3` | Number of successful JobSets to retain. |
| `failedJobSetsHistoryLimit` | int32 | `1` | Number of failed JobSets to retain. |

## Project layout

```
api/v1alpha1/          API types for the CronJobSet resource
cmd/main.go            Controller entry point
internal/controller/   Reconcile logic
config/crd/            Generated CustomResourceDefinition
config/rbac/           Generated RBAC role
```

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.
