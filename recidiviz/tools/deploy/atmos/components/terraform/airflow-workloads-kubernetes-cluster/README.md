# `airflow-workloads-kubernetes-cluster`

The GKE cluster that Airflow entrypoint pods run on, replacing Cloud Composer's
`composer-user-workloads` namespace. Its namespace, service accounts, and RBAC
live in the sibling `airflow-workloads-kubernetes-resources` component, so the
cluster can be recreated without the Kubernetes resources blocking it.

Provisions, per project:

- **Subnet `airflow-workloads`** in the `default` VPC, with VPC flow logs and
  Private Google Access. The VPC's Cloud NAT covers every subnet, so pod egress
  keeps the source addresses that state partners allowlist.
- **Cluster `airflow-workloads`**: Standard, regional, private nodes, Workload
  Identity, shielded nodes, `REGULAR` release channel. The control plane serves
  only its DNS endpoint, which authorizes callers with IAM; there is no
  authorized-network list.
- **Node pool `system`** for cluster add-ons.
- **Node pool `workloads`** for Airflow pods, labeled and tainted
  `recidiviz.org/airflow-workloads=true`. It autoscales between
  `workloads_total_min_node_count` and `workloads_total_max_node_count` and has
  image streaming on, so a burst of pods needs a few large nodes and later pods
  start on nodes that already hold the image.
- **Service account `airflow-workloads-nodes`** for the nodes, with the default
  node role and read access to the `appengine` Artifact Registry repository.

## Sizing

One `c4-highcpu-32` node fits about 30 raw data import pods (1 vCPU and up to
1.75 GiB each), so the default maximum of 8 nodes runs about 240 at once. Raise
`workloads_total_max_node_count` in the stack to go higher; the project's
regional CPU quota in `us-central1` bounds it.

## IP ranges

The defaults (`10.60.0.0/22` nodes, `10.60.4.0/22` services, `10.64.0.0/16`
pods) do not overlap the `default` VPC's subnets or Composer's secondary ranges
in `recidiviz-staging` or `recidiviz-123`. Before the first apply in a project,
check them against the Serverless VPC Access connector ranges and any VPN
remote ranges, which Terraform does not hold:

```bash
gcloud compute networks vpc-access connectors list --region us-central1 --project <project>
gcloud compute routes list --project <project> --filter "network~default$"
```

## Deploying

Atmos components are applied by hand and are not part of a release deploy. Apply
this component in a project before deploying Airflow code that sends pods to the
cluster there.

```bash
# From the repository root.
atmos terraform plan airflow-workloads-kubernetes-cluster -s recidiviz-staging
atmos terraform apply airflow-workloads-kubernetes-cluster -s recidiviz-staging
atmos terraform apply airflow-workloads-kubernetes-resources -s recidiviz-staging
# then the same with -s recidiviz-123
```

## Connecting with kubectl

```bash
gcloud container clusters get-credentials airflow-workloads \
  --region us-central1 --project <project> --dns-endpoint
```

## Upgrades

Airflow runs bare pods, which a node upgrade evicts and nothing restarts, so
the maintenance window confines upgrades to weekend daytime Pacific time.
