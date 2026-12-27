# Running on the data-platform cluster

TfL uses what the cluster already has: Airflow, Kafka (Strimzi) and ClickHouse. This folder adds
one image, two topics, one Kafka user and one Deployment. Run the commands from the repo root.

**1. Secrets.** The same three values from `.env`, in both namespaces. Values must not be quoted
in `.env`, because `oc` would keep the quotes.

```bash
for ns in data-platform-airflow data-platform-streaming; do
  oc create secret generic tfl-credentials -n $ns --from-env-file=<(
    grep -E '^(TFL_APP_KEY|CLICKHOUSE_USER|CLICKHOUSE_PASSWORD|TELEGRAM_BOT_TOKEN|TELEGRAM_CHAT_ID)=.' .env)
done
```

**2. Everything else.** The Deployment waits in `ImagePullBackOff` until the first build is done.

```bash
oc apply -k deploy/openshift
oc start-build tfl -n data-platform-airflow --follow
oc rollout status deploy/tfl-stream -n data-platform-streaming
```

**3. The DAGs.** The hosted Airflow reads them from the `data-platform` repository, so copy
`dags/tfl_dag.py` to its `dags/` folder and merge. A new ClickHouse also needs one `dbt build`.

## After a merge to main

```bash
oc start-build tfl -n data-platform-airflow --follow
oc rollout restart deploy/tfl-stream -n data-platform-streaming
```

Airflow pulls `tfl:latest` for every task, so it needs nothing. Copy the DAG file if it changed.

## Checks

```sql
SELECT count(), max(age_secs) FROM marts.mart_live_arrivals;     -- 0 rows: nothing arrives
SELECT * FROM raw.tfl_stream_errors ORDER BY inserted_at DESC LIMIT 5;
SELECT table, exceptions.text, last_poll_time FROM system.kafka_consumers;
```

## Stop or remove

`oc scale deploy/tfl-stream -n data-platform-streaming --replicas=0` stops the feed; the batch
DAGs go on. To remove it, drop the `raw.mv_tfl_*` views and the `raw.kafka_tfl_*` tables, then
`oc delete -f deploy/openshift/stream.yaml -f deploy/openshift/kafka.yaml`.

The password of the Kafka user is part of the definition of the `raw.kafka_tfl_*` tables, because
the ClickHouse user has no right to named collections. It gives access to the `tfl-` topics only.
After changing it, drop those tables and views and restart the Deployment.
