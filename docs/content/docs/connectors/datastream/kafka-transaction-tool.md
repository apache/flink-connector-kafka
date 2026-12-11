---
title: Kafka Transaction Tool
weight: 4
type: docs
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Kafka Transaction Tool

The Kafka transaction tool commits or aborts a lingering transaction from Flink's exactly-once
Kafka sink. Such a transaction can prevent consumers using `isolation.level=read_committed`
from progressing past the last stable offset. The tool runs as a standalone Java application;
it does not require a running Flink cluster.

{{< hint warning >}}
Use this tool only after the producing job has stopped and cannot restart. If normal Flink
recovery is possible, let Flink resolve the transaction. Committing exposes its records to
`read_committed` consumers; aborting permanently excludes them. Either operation can break
consistency with Flink checkpoints if applied to the wrong transaction.
{{< /hint >}}

## Obtain the tool

The executable artifact is `org.apache.flink:flink-connector-kafka-transaction-tool`, with
classifier `uber-jar`. For a connector release that publishes this artifact to Maven Central,
replace `<version>` with that release's version and download it using Maven:

```bash
mvn dependency:copy \
  '-Dartifact=org.apache.flink:flink-connector-kafka-transaction-tool:<version>:jar:uber-jar' \
  -DoutputDirectory=.
```

The downloaded file is `flink-connector-kafka-transaction-tool-<version>-uber-jar.jar`.
The plain JAR does not bundle the required dependencies. Do not assume the tool is present in
older connector releases; for an unreleased version, build it from source as described below.

To build a development version, run the following from the root of a Kafka connector checkout
that contains the `flink-connector-kafka-transaction-tool` module:

```bash
./mvnw clean package -pl flink-connector-kafka-transaction-tool -am -DskipTests
```

The executable JAR is produced under `flink-connector-kafka-transaction-tool/target/` as
`flink-connector-kafka-transaction-tool-<version>-uber-jar.jar`. The `-am` flag also builds the
required reactor modules. Use a Java runtime supported by the connector version you built.
In the commands below, set `TOOL_JAR` to the path of that executable JAR, then check its help:

```bash
java -jar "$TOOL_JAR" --help
```

## Configure access to Kafka

The tool must be able to reach the brokers and authenticate with the permissions required to
manage the target transaction. Both actions use Kafka's Admin API to check the transactional ID.
This check requires `Describe` permission on the ID. Fencing the producer or sending a commit
requires `Write` permission on the ID.
Supply Kafka client properties through `--command-config client.properties`. For example, a
cluster using TLS with a PEM truststore can use:

```properties
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/etc/kafka/ca.pem
max.block.ms=60000
```

Add the SSL client authentication or SASL settings required by your cluster, such as
`sasl.mechanism` and `sasl.jaas.config` for SASL authentication. Restrict access to files that
contain credentials. Without `--command-config`, Kafka's defaults apply.

Properties are loaded first. The command-line bootstrap servers and transactional ID override
`bootstrap.servers` and `transactional.id` in the file. The tool also always uses
`ByteArraySerializer` for `key.serializer` and `value.serializer`, overriding file settings.
Other producer settings are retained. Kafka uses `max.block.ms` for each transactional ID lookup,
for producer initialization during abort, and for the commit call. If omitted, the Kafka client
default applies.
Abort also gives the producer this long to close gracefully. Commit closes its producer with zero
grace time. The whole command can take longer than a single call. The broker controls transaction
expiry separately through `transaction.timeout.ms`.

## Resolve a lingering transaction

### 1. Stop the job and identify the original transaction

Confirm the producing job is stopped and disable automatic restarts, including restarts by an
external scheduler or operator. Ensure no other producer can reuse the transactional ID during
the intervention.

Use the job's checkpoint/savepoint information and logs to identify the exact transactional ID
and the checkpoint associated with the pending records. For a commit, obtain the original
producer ID and epoch recorded for that transaction in Flink state or logs. This tool does not
extract these values from checkpoints or list transactions.

| Commit-only option | Default | Meaning |
| --- | --- | --- |
| `--transaction-protocol` | `v1` | Protocol used to complete the transaction: `v1` or `v2`. |

Keep the default `v1` unless the original transaction is verified to have used V2. V2 requires
a producing Kafka client version of 4.0 or newer and a finalized broker `transaction.version`
feature level of at least 2 when the transaction began. Verify the original producer's runtime
version and configuration together with the broker features at that time. Current cluster
features, the producer epoch, or transaction describe output alone do not establish the original
protocol. The tool does not detect it automatically.

The default `v1` can complete an ongoing V2 transaction. However, a native V2 commit advances
the producer epoch, so a `v1` commit of a transaction that has already committed with V2 is
rejected; inspect the transaction state before interpreting that error. For a transactional ID
with earlier V1 transactions, using `v2` for an earlier V1 transaction can report it as already
committed even if that transaction was aborted.
Select `v2` only for a verified original V2 transaction.

Kafka administration tools can help inspect transaction state, but the broker's current
producer ID and epoch may describe a newer transaction after a job restart. Do not substitute
those values for the original transaction's metadata. If you cannot establish which transaction
belongs to the relevant Flink checkpoint, do not commit it manually.

### 2. Choose an outcome consistent with recovery

Commit only when the records belong to a completed checkpoint or savepoint whose output must
be retained, and verify how any later job restoration will account for those records. Committing
an uncheckpointed transaction can expose records that Flink will replay, producing duplicates.

Abort only when discarding the transaction's records is the intended recovery decision. If
Flink has already checkpointed the corresponding input progress, restoring that state will not
replay those records, so aborting can cause data loss. The abort operation fences the previous
producer for the supplied transactional ID; it does not select an old epoch. A restarted job
using that ID would also be affected.

### 3. Run the selected operation

Replace all example values with the verified transaction details. To resume and commit the
original transaction using the default `v1`:

```bash
java -jar "$TOOL_JAR" \
  --action commit \
  --bootstrap-servers broker1:9093 \
  --transactional-id flink-tx-1 \
  --producer-id 1005 \
  --epoch 4 \
  --command-config client.properties
```

For a transaction verified to have used protocol V2, add `--transaction-protocol v2` to the
commit command. This option is not accepted for abort.

Alternatively, to fence the producer and abort its open transaction:

```bash
java -jar "$TOOL_JAR" \
  --action abort \
  --bootstrap-servers broker1:9093 \
  --transactional-id flink-tx-1 \
  --command-config client.properties
```

Run only the selected operation. `--producer-id` and `--epoch` are required for commit and
rejected for abort.
Each option may occur only once, and positional arguments are not accepted.

Both actions ask the broker to describe the transactional ID. An unknown target, including one
deleted under `transactional.id.expiration.ms`, stops the action with exit code `2`. If an older
broker lacks `DescribeTransactions`, the tool warns and proceeds without the state check for
abort or for a commit whose ID is unchanged by trimming. Verify the ID and outcome manually
on these brokers. Fencing an unknown ID can create an empty entry. For a single ID, other lookup
failures stop the action with exit code `2`.

For a commit, pass the transactional ID exactly as it appears in the checkpoint. If the Kafka
client would trim leading or trailing whitespace, Flink may have registered either the literal
or the trimmed ID. The tool checks both forms and uses the checkpoint producer ID to distinguish
them. If one form matches that producer ID, the tool can use it even when Kafka denies `Describe`
access to the other form. After a producer ID rollover, the checkpoint producer ID is no longer
current. The tool can retry a padded ID in that case only if one spelling exists and the broker
confirms the other is absent. If the broker lacks the lookup or the target remains ambiguous, the
tool exits with code `2` before sending a commit.

The commit action uses the reported state to decide whether to send a request.

- For `ONGOING`, the tool sends the commit if the producer ID and epoch match the supplied values.
- For `PREPARE_COMMIT` or `COMPLETE_COMMIT` with the same producer ID, `v1` matches the supplied
  epoch and `v2` matches the next epoch. The tool reports the existing commit and exits with code
  `0` without sending a commit. Confirm that no later transaction used the transactional ID.
- A V2 commit at epoch `32766` rotates the producer ID. If the broker reports `COMPLETE_COMMIT`
  with a different producer ID at epoch `0`, the tool sends a V2 commit retry. The coordinator
  checks the supplied producer ID against the previous one and rejects an incorrect ID.
- Other states or mismatched identifiers stop the commit with exit code `2`.

Use abort only with a verified broker ID that is unchanged by trimming. Its Kafka producer trims
the configured ID before fencing, so a literal ID with surrounding whitespace could target a
different producer. Abort fences a known ID even if the broker already committed or aborted the
transaction, including after a `transaction.timeout.ms` expiry. The tool warns when the state
is no longer `ONGOING`. Fencing advances the epoch and preserves the existing outcome.

### 4. Handle an uncertain result

An abort failure after the existence check can occur after Kafka has already fenced the previous
producer. If producer initialization times out, an in-flight fencing request can still complete.
With the job still stopped, it is safe to repeat the same abort against the same cluster and
verified transactional ID. This applies only to retrying an abort; never
use abort to recover from an uncertain commit.

If the state check, producer creation or local transaction resumption fails, the tool exits
with code `2`. This invocation did not attempt to commit. An earlier commit attempt may still
have succeeded.

If Kafka's commit call times out or is interrupted, the tool exits with code `3`. The outcome
is **unknown**. Kafka may already have accepted or completed the commit. Keep the job stopped and inspect
Kafka's transaction state and broker logs. If retrying, retry only `commit` with the **same
transactional ID, producer ID, epoch, and transaction protocol**, against the same cluster.
Never switch to `abort` after an uncertain commit.
Do not interpret a nonzero exit code as proof that the transaction was not committed.

If a signal stops the tool while a commit is in flight, for example Ctrl-C or `SIGTERM`, the JVM
exits with the code of that signal (typically `130` or `143`) and prints no outcome message.
Treat this like exit code `3`: the outcome is unknown.

After a fencing or protocol-related error, keep the job stopped and inspect the original
producer's logs and configuration. Do not guess or switch protocols to try to bypass the error.

The tool uses the following exit codes:

| Exit code | Meaning |
| --- | --- |
| `0` | The requested operation completed successfully, the transaction was already committed, or help was explicitly requested with `--help` or `-help`. |
| `1` | The command line was empty or could not be parsed. The tool displays usage. |
| `2` | Configuration, validation, or another operation error occurred. Inspect the error and broker state before deciding what to do next. |
| `3` | A commit timed out or was interrupted; its outcome is unknown. Do not abort. |

### 5. Verify before restarting

Confirm the intended transaction outcome using Kafka administration tools and broker logs.
Check that affected `read_committed` consumers progress and that the expected records are
visible after commit, or excluded after abort. Consumer progress alone does not prove that the
correct transaction was resolved. Record the transaction identifiers, chosen action, and result,
then verify that the planned Flink restore point is consistent with that outcome before allowing
the job to restart.
