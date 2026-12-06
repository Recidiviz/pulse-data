# `airflow-workloads-kubernetes-resources`

The namespace and identities for Airflow entrypoint pods in the
`airflow-workloads` GKE cluster (see `airflow-workloads-kubernetes-cluster`).

Provisions, per project:

- **Namespace `airflow-workloads`** and the **Kubernetes service account
  `airflow-workloads`** that pods run as.
- **Google service account `airflow-workloads@<project>`**, which the Kubernetes
  service account acts as through Workload Identity
  (`roles/iam.workloadIdentityUser` plus the `iam.gke.io/gcp-service-account`
  annotation). Its project roles are listed in `iam.tf`.
- **Role `airflow-pod-launcher`**, bound to the service account Composer runs
  Airflow workers as, so workers can create, follow, and delete pods in the
  namespace and nothing else in the cluster.
- **Custom role `airflowWorkloadsClusterConnect`**, granted to the same
  service account, so workers can reach the control plane's DNS endpoint.

## Access granted outside this component

The pods' service account also needs these, which reference its email and so
can only be added once this component has been applied in the project:

- Membership in the state data access groups, in
  `recidiviz/big_query/config/state_data_access_group_sa_memberships.yaml`.
  BigQuery row access to state data comes from these groups, not from project
  roles.
- An entry in `CALLER_BY_SERVICE_ACCOUNT` in
  `recidiviz/services/identity/authorization.py`.
- `roles/bigquery.dataEditor` on the tracker table in the
  `us-ut-bq-export-tables` component.

## Adding a role

Pods previously ran as the Compute Engine default service account, whose access
came mostly from `roles/editor`. If an entrypoint fails with a permission error
after moving to this cluster, add the predefined role that covers the missing
permission to `workload_project_roles` in `iam.tf`.

## Deploying

Apply `airflow-workloads-kubernetes-cluster` first; this component reads the
cluster's DNS endpoint from its state.

```bash
# From the repository root.
atmos terraform plan airflow-workloads-kubernetes-resources -s recidiviz-staging
atmos terraform apply airflow-workloads-kubernetes-resources -s recidiviz-staging
# then the same with -s recidiviz-123
```
