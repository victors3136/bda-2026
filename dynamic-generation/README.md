# Cluj-Napoca traffic pipeline — university demo

Implements generation/ingestion only: synthetic traffic on a real road network, private
Kafka, and enriched events for future consumers. **Not production.**

The original MSK attempt hit `SubscriptionRequiredException` on the new AWS Free plan;
**MSK was never created**. The applied replacement uses cheaper private EC2 Kafka and
reuses resources from the partial first apply. EC2 eligibility was checked in this account;
other accounts must check their own plan, quotas and permissions.

```mermaid
flowchart LR
    HF[Hugging Face: 7,427 roads] -->|local pinned snapshot| S3[Private versioned S3]
    EB[EventBridge: every minute] --> P[Go producer Lambda]
    S3 --> P
    P --> RAW[Kafka: cluj-traffic-raw]
    RAW -->|self-managed Kafka mapping| I[Go ingestion Lambda]
    S3 --> I
    I --> OUT[Kafka: cluj-traffic-events]
    I --> Q[SQS quarantine / oversized payloads in S3]
    OUT -. not deployed .-> D[Independent Redis / Delta Lake consumers]
```

## Infrastructure and demo limits

- One **Apache Kafka 3.9.1 KRaft broker/controller**, Amazon Linux 2023, Corretto 17.
  Kafka is an archived, pinned release for a short isolated demo, not a maintained
  production recommendation. There is no multi-node resilience.
- Default `t3.small`: **2 GiB RAM**, standard CPU credits (no surplus-credit charging),
  maximum JVM heap **512 MiB**; encrypted **12 GiB gp3** root disk, deleted on termination.
- Two private subnets/AZs; broker in the first AZ. **No NAT, internet gateway, public
  IP, or SSH access.** Bootstrap retrieves prepared artifacts from S3, not the internet.
- Kafka clients use **PLAINTEXT TCP 9092**, restricted to the Lambda security group
  and poller security group (the broker group). **No TLS, authentication, or Kafka IAM
  client authorization.** The KRaft controller port stays on loopback.
- Two topics, replication factor **1**, initially three partitions each, configurable
  from one to **six per topic**, and default **24-hour retention**. Bounded disk and
  retention do not guarantee permanent history or survival after termination.
- Three interface endpoints — **Lambda, STS, SQS**, each in both AZs — remain billable.
  Lambda/STS serve the on-demand Kafka poller; S3 uses a gateway endpoint.
- Three Go Lambdas: producer, ingestion, apply-time topic initializer; private encrypted,
  versioned S3, encrypted failure/quarantine SQS queues, EventBridge, CloudWatch logs
  and alarms. Notifications require existing actions via `alarm_action_arns`.

Not included: Redis/Delta Lake consumers, Spark, Streamlit, live TomTom polling,
arbitrary-GPS map matching, or tracked vehicle trajectories.

## Prerequisites and AWS login

- Go **1.23.8+**, Python **3.10+**, `zip`, Terraform **1.5+** (below 2.0), AWS CLI v2.
  Seven mocked Terraform tests need **1.9+**; AWS provider is pinned to **5.100.x**.
- Local internet for dependencies, Hugging Face and official Kafka/Corretto archives.
- AWS permissions for EC2/VPC/endpoints, S3, SQS, Lambda, IAM, EventBridge, CloudWatch
  and SSM, including `iam:PassRole` and topic-initializer invocation. Default: `eu-central-1`.

AWS CLI v2 is installed locally. Authenticate yourself **in the browser**, never in chat.
The prior session used root; switch to a suitable **IAM deployment identity/role**.
IAM browser login needs `SignInLocalDevelopmentAccess`; Identity Center users can
instead configure SSO and use `aws sso login`.

```sh
aws login --profile cluj-login --region eu-central-1
```

Provider 5.100 predates browser-login credentials. The local shared AWS configuration
bridges them through `cluj-terraform` using `credential_process`:

```ini
# Local AWS shared config: ~/.aws/config (never commit).
[profile cluj-login]
region = eu-central-1
output = json

[profile cluj-terraform]
region = eu-central-1
output = json
credential_process = /opt/homebrew/bin/aws configure export-credentials --profile cluj-login --format process
```

Never print credential-process output or share keys, passwords, MFA/login codes,
or credential-bearing URLs. Other environments can use the standard AWS credential chain.

## Prepare and deploy

Run from the repository root. Copy
[terraform/terraform.tfvars.example](terraform/terraform.tfvars.example) to ignored local
[terraform/terraform.tfvars](terraform/terraform.tfvars), setting `aws_profile = "cluj-terraform"`.

```sh
make setup
make dataset
make broker
make build
make validate
make test
make preflight
make plan
make apply
make verify
```

- `setup` creates the Python virtual environment; `dataset` prepares the road snapshot.
- `broker` downloads official Kafka/Corretto tarballs and verifies Apache SHA-512 /
  Corretto SHA-256 checksums. Terraform uploads ignored artifacts to S3; EC2 verifies
  SHA-256 again before extraction. Corretto pins major 17, not a patch release.
- `build` creates Linux x86-64 producer, ingestion and topic-initializer ZIPs.
- `validate` checks Terraform formatting/schema; `test` runs Go race tests, vet and
  **seven mocked Terraform tests**, which provision no AWS resources.
- `preflight` checks identity, not comprehensive service eligibility. Review plan/cost
  before confirming apply; no target automatically approves deployment.

Terraform does not build artifacts; missing snapshot, tarballs or ZIPs fail planning.
The broker address is known at plan time: **10.42.0.45:9092** for the default CIDR.
This avoids provider 5.x's unknown self-managed endpoint issue; changing the CIDR changes
the address. In-VPC topic creation precedes the mapping and schedule.

## Dataset and event contract

[scripts/prepare_dataset.py](scripts/prepare_dataset.py) uses the **7,427-row train split**
of `victors3136/cluj-napoca-road-network`, pinned to Hugging Face commit
`272dc59e380d38e0b59116221d68f67e206495d7`. It validates IDs, lengths, baseline speeds
and centroids, retaining original columns/nulls. Terraform uploads a content-addressed
snapshot; Lambdas cache it and do not call Hugging Face per event.

Defaults: **100 observations per minute**, independently sampled roads at exact centroids.
Speeds use historical/baseline data, bounded randomness, Bucharest rush-hour timing,
speed caps and closures. **Not live readings**; `stream_id` is a label, not a trajectory.

Representative raw event (the actual record also carries `dataset_revision`):

```json
{
  "schema_version": 1,
  "event_id": "4af77f609a3096763c45d531eb836bfc",
  "stream_id": "car_42",
  "edge_id": "5040332043_3281734363_0",
  "segment_id": "5040332043_3281734363_0",
  "timestamp": 1797159600000,
  "latitude": 46.7554476701974,
  "longitude": 23.560459314122724,
  "speed_kmh": 12.8,
  "source": "simulation"
}
```

Kafka keys are `edge_id`; `timestamp` is UTC Unix **epoch milliseconds**. EventBridge
`id` and ISO-8601 `time` seed reproducible batches/IDs for unchanged code/snapshot retries;
direct invocation needs both fields.

Ingestion validates identity, revision, road and centroid, then adds the complete `road`
row, dataset/match metadata, `ingested_at`, congestion ratio, travel time/delay,
`is_stopped`, and raw-topic `kafka_source` offsets. Stopped travel time/delay are null.
The Redis schema selects `stream_id`, `timestamp`, `latitude`, `longitude`, `speed_kmh`,
and optional `segment_id`; **the producer now emits `segment_id = edge_id`**. Ingestion
fills an omitted alias and rejects conflicts. Consumers should ignore extra JSON fields.

## Downstream configuration and delivery

Independent batch/Redis consumers should read **cluj-traffic-events**, with different
consumer groups. They need private broker connectivity and an explicitly allowed
security-group path to TCP 9092. Use PLAINTEXT, **not the old MSK IAM client configuration**.
Outputs expose brokers, topics, VPC, subnets and broker security group for consumer stacks.

Optional sensitive `redis_url` (`redis://` / `rediss://`) and `delta_lake_url` (for example
a table's `s3://` URI) may stay empty. Supply secrets only in ignored local settings.
Terraform stores them with broker/topic settings in SSM **SecureString**
`/cluj-traffic/downstream/config` (project-name dependent); only its name is output.
Consumers need `ssm:GetParameter`, decryption permission and SSM network access; this
VPC has **no SSM interface endpoint**. Setting URLs does not start/connect consumers;
neither Lambda writes directly to these stores. Sensitive values remain in Terraform state.

Delivery is **at least once**. Downstream stores must deduplicate/upsert using `event_id`
or raw `kafka_source` topic/partition/offset; idempotence does not deduplicate invocations.
Group `cluj-traffic-ingestion` starts at `TRIM_HORIZON`; committed offsets take precedence.
Changing the group requires mapping replacement.

Invalid/unknown/old-revision events go to SQS; oversized payloads go under `rejected/`
in S3 with a queue reference. Queues retain messages 14 days. Infrastructure errors
retry batches, but there is **no whole-batch ingestion outage archive**: records can
expire before recovery. Generator delivery/failure queues do not cover that loss.
Pause generation, drain backlog, then change snapshots to avoid old-revision quarantine.
Initialization does not mutate existing topics' partitions/retention; changes require
private Kafka administration. Replication 1 and a disposable disk are not durable storage.

## Verify and operate

Verified migration status: replacement applied, topics created, private broker running,
Lambdas Active and mapping Enabled/OK. Live checks observed `published=100` and positive
`enriched` batches with `rejected=0`; all failure queues were empty. This verifies the
generation/ingestion layer, not separately managed Redis or Delta Lake consumers.

`make verify` performs read-only checks of the running EC2 instance, active/updated
functions, mapping state (and displays its processing result), positive producer and
ingestion log markers in the last 15 minutes, and visible failure-queue counts. It does
not display credentials/URL values, consume Kafka records, or delete queue messages.
Allow several minutes for poller startup; healthy logs show `published=100` and
`enriched=... rejected=0`. A laptop without private network access cannot inspect Kafka.

Set `schedule_enabled = false` and reapply to pause generation; ingestion can drain.
For stalls, inspect mapping state/results, endpoint/security-group access, AWS IAM,
CloudWatch errors, OffsetLag and queues. Notifications are optional; tune the
silent-ingestion alarm when changing the default one-minute schedule.

### Current pause and resumption

The demo is **paused while awaiting the other teams**. Ignored local Terraform settings
have `demo_paused = true` and `schedule_enabled = false`. The schedule and Kafka mapping
are disabled, EC2 is gracefully stopped, and Lambda/STS/SQS interface endpoints were
removed to stop their hourly charges. EBS/Kafka data, S3, queues, logs, configuration,
and the free S3 gateway endpoint are retained. `make verify` checks this paused state.
Storage is not free; queue/log retention still applies, and old Kafka data can expire
when the broker resumes its 24-hour retention checks. Lambda functions remain deployed
but have no active automatic triggers; do not invoke them manually while paused.

To resume, authenticate, start the existing broker and wait until it is running **before**
enabling traffic. Then set `demo_paused = false` and `schedule_enabled = true` in local
settings, review `make plan`, and run `make apply` to recreate private endpoints and
enable the mapping/schedule. Allow the poller to initialize, then run `make verify`.
Do not change broker code or topic settings during a paused apply: initialization needs
the broker running. Destroy is still a separate, destructive operation.

## Cost, state and destructive cleanup

This is **not guaranteed free**. Published Frankfurt `t3.small` Linux pricing is **USD 0.024/hour**;
three interface endpoints across two AZs mean **six endpoint-AZ hours per hour**,
roughly USD 0.06/hour before data processing. These are estimates, not a finalized local
quote or total. EBS, S3, Lambda, SQS and CloudWatch add charges; credits are not guaranteed.
Disabling generation **does not stop EC2, EBS or endpoint charges**. Stopping the instance
saves compute only; EBS and endpoints stay billable and Kafka becomes unavailable.

Keep local settings, Terraform state/plans, prepared data and build artifacts ignored.
Use an encrypted backend with locking before collaboration; retain dependency lockfiles.

**Export needed records first.** `make destroy` runs Terraform destroy with
`-var='force_destroy_dataset_bucket=true'` and prompts for confirmation. It deletes
the broker and its EBS/Kafka data, **all bucket object versions including rejected
payloads and bootstrap archives**, and failure/quarantine queues, along with the stack.
The bucket's normal default is protected from automatic emptying; this target explicitly
overrides that protection. Do not use it for records that must be retained.