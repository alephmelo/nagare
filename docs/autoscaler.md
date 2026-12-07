# Autoscaler

Nagare can provision Docker or EC2 workers when a pool’s queue exceeds its threshold. Every 30 seconds the master checks queue depth, the global cloud worker limit, and each pool’s cooldown. It retires cloud workers after their queues and active assignments have stayed empty for the configured idle period. Instance state is stored in SQLite and reconciled with the provider on startup.

Autoscaling is disabled by default. Change `autoscaler.enabled` in the master configuration and restart Nagare to activate it.

## Docker provider

Build the [worker image](../Dockerfile.worker) from the repository root. The image compiles the worker inside Docker for the target architecture. Its binary excludes the dashboard and AWS SDK.

```bash
docker build -t nagare:latest -f Dockerfile.worker .
```

In `nagare.yaml`, enable the provider and set a join address reachable from the worker container. The following example uses Docker Desktop.

```yaml
worker_pools:
  default: 1

autoscaler:
  enabled: true
  provider: docker
  scale_up_threshold: 3
  max_cloud_workers: 5
  scale_down_idle_mins: 2
  cooldown_secs: 30
  docker:
    image: nagare:latest
    network: bridge
    master_addr: http://host.docker.internal:8080
```

On Linux, use `network: host` and `master_addr: http://localhost:8080` for a master on the same host. For a containerized master, attach the workers to its shared Docker network and set `master_addr` to a reachable address on that network. The Docker provider’s `master_addr` overrides the master’s `--master-addr`.

Start Nagare with the example workflows and trigger the [Docker stress-test DAG](../examples/dags/autoscale_stress_test.yaml).

```bash
./nagare --config nagare.yaml --dags examples/dags
```

```bash
./nagare trigger autoscale_stress_test
curl -fsS -H "Authorization: Bearer $NAGARE_API_KEY" http://localhost:8080/api/autoscaler/status | jq
```

The DAG queues eight 45-second tasks and sets its scale-up threshold to 2 with a cap of three cloud workers. Use `docker ps` and the status endpoint to watch new workers register and leave after the idle period.

## AWS EC2 provider

Use a Nagare release or a source build with the AWS SDK enabled. Builds tagged `noaws` exclude the EC2 client. Configure credentials on the master using an `aws.profile` from the AWS shared config or the SDK’s default credential chain. The latter can use environment credentials, local AWS shared credentials, or an instance profile on the master.

The following example uses an AMI with a compatible Nagare binary installed at `/usr/local/bin/nagare`.

```yaml
worker_pools:
  default: 1

autoscaler:
  enabled: true
  provider: aws
  scale_up_threshold: 3
  max_cloud_workers: 2
  scale_down_idle_mins: 5
  cooldown_secs: 60
  aws:
    region: us-east-1
    instance_type: t3.nano
    ami_id: ami-XXXXXXXXXX
    security_group: sg-XXXXXXXX
    subnet_id: subnet-XXXXXXXX
    # profile: staging
```

The master needs permission to run, tag, describe, and terminate EC2 instances. Set `aws.iam_instance_profile` when worker instances need their own AWS role. The field accepts a name or ARN. The master’s AWS identity also needs permission to pass that role when launching those workers.

Set `--master-addr` to a URL the worker subnet can reach. The worker initiates its connection to the master. For a private VPC deployment, allow worker egress to the master listener and master ingress from the worker security group.

```bash
./nagare --config nagare.yaml --master-addr http://10.0.1.10:8080 --dags examples/dags
```

For workers that download the binary during boot, supply `aws.ami_id` for the base image, an HTTPS `aws.nagare_download_url`, and its 64-character lowercase `aws.nagare_download_sha256`. The image needs `curl`, `sha256sum`, and `install`. Bootstrap verifies the digest before installing the binary and logs worker startup to `/var/log/nagare-worker.log`.

With the example directory loaded, run `./nagare trigger aws_autoscaler_test` to exercise provisioning. The [AWS test DAG](../examples/dags/aws_autoscaler_test.yaml) queues six 30-second tasks and sets a threshold of 3 and a cap of two cloud workers.

## Worker authentication and pools

Set `NAGARE_WORKER_TOKEN` in the master process environment to require a shared Bearer credential for worker registration, heartbeat, polls, logs, and results. The master forwards it to provisioned workers as `NAGARE_WORKER_TOKEN`. Docker daemon administrators and principals allowed to inspect EC2 user-data can read provisioned credentials. Dashboard and operator commands use `NAGARE_API_KEY` separately.

A provisioned worker serves the pool that caused it to scale up. Use a zero local pool size to rely on remote or auto-provisioned workers for a pool.

```yaml
worker_pools:
  default: 2
  gpu_workers: 0
```

Set `pool: gpu_workers` on tasks that should use that pool. With AWS, a queued container task that requests GPUs causes scale-up to select `aws.gpu_instance_type` when set. `aws.gpu_cost_per_hour` applies to that instance type.

## Configuration reference

These fields go under `autoscaler` in `nagare.yaml`.

| Key | Default | Description |
|---|---|---|
| `enabled` | `false` | Enable the autoscaler at master startup |
| `provider` | — | `docker` or `aws`, required when enabled |
| `scale_up_threshold` | `3` | Scale when a pool has strictly more queued tasks than this threshold |
| `max_cloud_workers` | `5` | Maximum cloud workers across all pools |
| `scale_down_idle_mins` | `10` | Minutes without queued work or active assignments |
| `cooldown_secs` | `60` | Minimum seconds between scale-ups for one pool |
| `docker.image` | `nagare:latest` | Image that contains the `nagare` binary |
| `docker.network` | `host` | Docker network used by worker containers |
| `docker.master_addr` | Master `--master-addr` | Override the join address for Docker workers |
| `aws.region` | — | EC2 region |
| `aws.instance_type` | — | Default EC2 instance type |
| `aws.gpu_instance_type` | — | EC2 instance type when the pool has a queued task requesting GPUs |
| `aws.ami_id` | — | Required AMI ID |
| `aws.security_group` | — | Required security group ID |
| `aws.subnet_id` | — | Required subnet ID |
| `aws.key_name` | — | Optional EC2 SSH key pair name |
| `aws.iam_instance_profile` | — | Optional worker instance profile name or ARN |
| `aws.nagare_download_url` | — | HTTPS download URL for bootstrapping Nagare |
| `aws.nagare_download_sha256` | — | SHA-256 digest required with `nagare_download_url` |
| `aws.profile` | — | Named AWS shared-config profile |
| `aws.cost_per_hour` | `0` | Estimated USD per hour for the default EC2 instance type |
| `aws.gpu_cost_per_hour` | `0` | Estimated USD per hour for the GPU EC2 instance type |

## API endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/autoscaler/status` | Report enabled state, provider, per-pool queue depth, and instances |
| `GET` | `/api/autoscaler/costs` | Report recorded cloud hours and estimated costs using configured instance rates |

## Troubleshooting

- **Worker starts but never registers.** Check the join address from the worker’s network and confirm the worker token matches the master. Consult `docker logs` or `/var/log/nagare-worker.log`.
- **Scale-up never triggers.** Check that the enabled configuration is loaded. Check queued tasks in `/api/autoscaler/status` and compare them with the effective threshold, cooldown, and total worker cap. With a threshold of 3, at least four queued tasks must remain when the autoscaler evaluates the pool.
- **Docker provider cannot connect.** Start the Docker daemon and check access from the master process with `docker info`.
