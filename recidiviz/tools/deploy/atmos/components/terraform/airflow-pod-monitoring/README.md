# `airflow-pod-monitoring`

Cloud Monitoring dashboard and logs-based metrics for Airflow entrypoint pods,
wherever they run: the `airflow-workloads` GKE cluster's `airflow-workloads`
namespace and each Composer environment's `composer-user-workloads` namespace.

Provisions, per project:

- **`google_monitoring_dashboard.airflow_pods`**: "Airflow Pods — Resources &
  Cluster Capacity", four rows:
  - **Pod activity:** running pods by entrypoint and by cluster, and pending
    pods on the `airflow-workloads` cluster.
  - **Pod resource usage:** peak CPU and memory against each pod's request, by
    entrypoint and by state.
  - **Cluster capacity:** node count and allocatable-vs-requested CPU and
    memory, split by cluster, for each Composer cluster's `recidiviz-pod-node`
    Autopilot nodes (`gk3-…-nap-…`) and the `airflow-workloads` cluster's
    `workloads` node pool.
  - **Scheduling failures and preemptions:** the logs-based metrics below.
- **`google_logging_metric.airflow_pod_preemptions`** and
  **`airflow_pod_failed_scheduling`**: `Preempted` and `FailedScheduling`
  events for every Airflow pod, labeled by `task` (the pod name without its
  random suffix).
- **`google_logging_metric.raw_data_pod_preemptions`** and
  **`raw_data_pod_failed_scheduling`**: the same events for raw data import
  pods only, labeled by `step`. They predate the generic pair and were added
  for the chunk-normalization preemption flakiness
  ([OBT-2245](https://linear.app/recidiviz/issue/OBT-2245)).

All four metrics exclude the warm-pool placeholder pods
(`recidiviz/airflow/dags/utils/warm_pool.py`, `WARM_POOL_NAME_PREFIX = "warm-pool-"`),
whose preemptions are the pool doing its job.

## Filters

The dashboard has four filters: cluster, entrypoint, state, and DAG. The last
three are pod labels (`recidiviz.org/entrypoint`, `recidiviz.org/state_code`,
`dag_id`) that `RecidivizKubernetesPodOperator` and `KubernetesPodOperator` put
on every pod.

- For the raw data import view, set the entrypoint filter to
  `RawDataFileChunkingEntrypoint` and `RawDataChunkNormalizationEntrypoint`.
- The entrypoint, state, and DAG filters do not narrow the capacity row's node
  series or the last row, because nodes and Kubernetes events do not carry pod
  labels.

## Alerts

The `data-platform-alerting` component has an alert on
`airflow_pod_failed_scheduling`. In a project that has both components, apply
this one first so the metric exists.

## Deployed to

`recidiviz-staging` and `recidiviz-123`, via the matching stack manifests under
`recidiviz/tools/deploy/atmos/stacks/`.

## Deploying

```bash
# From the repository root.
atmos terraform plan airflow-pod-monitoring -s recidiviz-staging
atmos terraform apply airflow-pod-monitoring -s recidiviz-staging
# then the same with -s recidiviz-123
```

## Editing the dashboard

`dashboard.json.tftpl` is a Terraform template: `${name}` is a value passed in
from `dashboard.tf`, and `$${...}` is a literal Cloud Monitoring legend
template. The Monitoring API validates the dashboard on apply, so apply to
staging to check a change.
