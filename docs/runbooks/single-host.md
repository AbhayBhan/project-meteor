# Single-host deployment and recovery

## Start on a new host

Select the EC2 class, Region, and encrypted EBS capacity using the measured workload, acceptable recovery time, and cost budget. Use an instance role for approved Lambda function ARNs and access to the backup bucket and secret store. Keep the Kafka and PostgreSQL data on an encrypted Docker data volume that mounts before services start. Restrict inbound security-group access to HTTPS and the agreed administrative path. On this topology, stopping the host stops the platform. [EC2 instance roles](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html) · [EBS encryption](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-encryption.html)

1. Mount the Docker data volume and confirm filesystem space and permissions.
2. Install Docker/Compose and copy the reviewed source and deployment files to the host.
3. Provision local configuration from the approved secret store with restrictive read permissions. Keep the database credentials, ingestion token, administrator token and optional viewer token distinct. Set the HTTPS allowlist and Lambda enable flag only for approved destinations.
4. Start `docker compose up --build -d --wait`. Confirm the published API and dashboard ports are bound to host loopback and Kafka, PostgreSQL, delivery, aggregation, and the collector have no host port mappings.
5. Terminate HTTPS at a reverse proxy. Route `/api/v1/events` to the loopback API. Limit the dashboard and `/api/v1/admin/` to the administrative network. Keep `/metrics` and Prometheus private. Match proxy body limits to the API and preserve streaming for `/api/v1/health/stream`.
6. Confirm all service probes, submit one authorized test event, inspect processing and destination status, and record rollback instructions before adding traffic.

## Backup

Create a consistent PostgreSQL dump from the running database. Protect it as data because queued deliveries can contain event bodies.

```sh
mkdir -p .local/backups
sh scripts/backup-postgres.sh .local/backups/meteor-2026-11-28.dump
```

Store approved backups off host in an encrypted bucket. Preserve the Compose files, data volumes' identity, and secret references alongside the backup manifest. Record the recovery point and validate checksums after upload. For a coordinated Kafka/PostgreSQL recovery point, gracefully stop event admission and workers before stopping and snapshotting both data volumes. A standalone PostgreSQL dump does not contain Kafka records, transaction markers, or Kafka group offsets. A live filesystem copy of Kafka can be inconsistent. [EBS snapshot procedure](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-creating-snapshot.html)

## Restore and verify

Restore a reviewed archive into a **new** database and verify before switching the API and workers over. The restore helper refuses existing databases.

```sh
sh scripts/restore-postgres.sh .local/backups/meteor-2026-11-28.dump meteor_recovered
```

For a full checkpoint recovery, restore the matching Kafka volume and verify its topic IDs, partition counts, retention, and earliest available offsets against the restored database. Do not advance an aggregate past a missing checkpointed offset. Do not replay terminal deliveries without reviewing their idempotency behavior and the recovery point. Re-run the schema and pipeline smoke tests on the recovered, isolated stack, verify status and aggregate values, then test read-only admin access. Resume approved egress after checking destination revisions and pending jobs.

## Monitor

Use the optional observability overlay for private Prometheus scraping and OTLP. Review unhealthy dependency alerts, disk usage on container volumes, Kafka retention, delivery retry backlog, and checkpoint age. Configure alert delivery and retention for the actual environment. Keep the Compose stack on bounded resources and size PostgreSQL status, delivery, and aggregate tables based on observed growth. Preserve status deduplication for at least the input replay horizon before pruning.

A local PostgreSQL restore drill verifies the archive and target database. A fresh-instance EC2 rebuild, off-host transfer, EBS restore, and RPO/RTO measurement require the approved AWS environment.
