/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.kafka.tool;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.kafka.sink.KafkaCommittable;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaWriterState;
import org.apache.flink.connector.kafka.sink.TwoPhaseCommittingStatefulSink;
import org.apache.flink.connector.kafka.testutils.KafkaUtil;
import org.apache.flink.connector.kafka.testutils.TestKafkaContainer;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.io.SimpleVersionedSerialization;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.test.junit5.InjectClusterClient;
import org.apache.flink.test.junit5.InjectMiniCluster;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.testutils.junit.SharedObjectsExtension;
import org.apache.flink.testutils.junit.SharedReference;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTransactionsOptions;
import org.apache.kafka.clients.admin.TransactionDescription;
import org.apache.kafka.clients.admin.TransactionListing;
import org.apache.kafka.clients.admin.TransactionState;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import static org.apache.flink.connector.kafka.testutils.KafkaUtil.createKafkaContainer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

@Testcontainers
class KafkaTransactionManagerITCase {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaTransactionManagerITCase.class);

    @Nested
    class AbortAndCommitTests extends KafkaTransactionTestBase {

        @Test
        void testAbortSucceedsWhenProducerCloseFails() {
            final String topic = "abort-close-failure";
            final String transactionalId = "abort-close";
            createLingeringTransaction(topic, transactionalId, "aborted");
            final Properties properties = new Properties();
            properties.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, FailingClosePartitioner.class);

            new KafkaTransactionManager(properties)
                    .abortTransaction(kafkaContainer.getBootstrapServers(), transactionalId);

            try (KafkaAdminAssert admin = KafkaAdminAssert.assertThat(kafkaContainer)) {
                admin.transactions()
                        .extractingStates()
                        .extractingByKey(transactionalId)
                        .isIn(TransactionState.COMPLETE_ABORT, TransactionState.EMPTY);
            }
            assertThat(consumeRecords(topic, "read_committed")).isEmpty();
        }

        @Test
        void testAbortRetainsInitFailureWhenProducerCloseFails() {
            final String topic = "rejected-abort-close-failure";
            final String transactionalId = "rejected-abort-close";
            createLingeringTransaction(topic, transactionalId, "pending");
            final Properties properties = new Properties();
            properties.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, FailingClosePartitioner.class);
            // The broker rejects InitProducerId when this exceeds transaction.max.timeout.ms.
            properties.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, Integer.MAX_VALUE);

            final Throwable failure =
                    catchThrowable(
                            () ->
                                    new KafkaTransactionManager(properties)
                                            .abortTransaction(
                                                    kafkaContainer.getBootstrapServers(),
                                                    transactionalId));

            assertThat(failure)
                    .cause()
                    .isInstanceOf(KafkaException.class)
                    .hasMessageContaining("transaction.max.timeout.ms");
            assertThat(failure.getCause().getSuppressed())
                    .singleElement()
                    .isInstanceOf(KafkaException.class);
        }

        @Test
        void testAbortSpecificTransactionOnly() {
            // given
            final String topic = "test-abort-isolation";
            final String transactionIdPrefix = "testAbortTarget-";

            // Two ongoing transactions
            // Target - the one we want to abort
            final String targetTxId = transactionIdPrefix + "target";
            final String targetData = "data-to-abort";
            createLingeringTransaction(topic, targetTxId, targetData);

            // Neighbor - must remain unaffected
            final String neighborTxId = transactionIdPrefix + "neighbor";
            final String neighborData = "data-keep-alive";
            createLingeringTransaction(topic, neighborTxId, neighborData);

            try (KafkaAdminAssert adminAssert = KafkaAdminAssert.assertThat(kafkaContainer)) {
                adminAssert
                        .transactions()
                        .extractingIds()
                        .containsExactlyInAnyOrder(targetTxId, neighborTxId);

                adminAssert
                        .transactions()
                        .extractingStates()
                        .containsEntry(targetTxId, TransactionState.ONGOING)
                        .containsEntry(neighborTxId, TransactionState.ONGOING);
            }
            assertThat(consumeRecords(topic, "read_committed")).isEmpty();

            // when
            final KafkaTransactionManager tool = new KafkaTransactionManager();
            tool.abortTransaction(kafkaContainer.getBootstrapServers(), targetTxId);

            // then
            try (KafkaAdminAssert adminAssert = KafkaAdminAssert.assertThat(kafkaContainer)) {
                // COMPLETE_ABORT is transient and may transition to EMPTY.
                adminAssert
                        .transactions()
                        .extractingStates()
                        .extractingByKey(targetTxId)
                        .isIn(TransactionState.COMPLETE_ABORT, TransactionState.EMPTY);

                adminAssert
                        .transactions()
                        .extractingStates()
                        .containsEntry(neighborTxId, TransactionState.ONGOING);

                // Verify we didn't create any unrelated transactions during abort
                adminAssert
                        .transactions()
                        .extractingIds()
                        .containsExactlyInAnyOrder(targetTxId, neighborTxId);
            }

            // Committed Consumer should see NOTHING (Target aborted, Neighbor still open)
            assertThat(consumeRecords(topic, "read_committed")).isEmpty();

            // Uncommitted Consumer should see everything (aborted messages exist in log, just
            // marked aborted)
            assertThat(consumeRecords(topic, "read_uncommitted"))
                    .contains(targetData, neighborData);
        }

        @Test
        void testAbortUnknownTransactionalIdFailsWithoutCreatingTransaction() {
            final String transactionalId = "unknown-" + UUID.randomUUID();

            try (KafkaAdminAssert adminAssert = KafkaAdminAssert.assertThat(kafkaContainer)) {
                adminAssert.transactions().extractingIds().doesNotContain(transactionalId);

                final KafkaTransactionManager manager = new KafkaTransactionManager();
                assertThatThrownBy(
                                () ->
                                        manager.abortTransaction(
                                                kafkaContainer.getBootstrapServers(),
                                                transactionalId))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("Unknown transactional ID")
                        .hasMessageContaining(transactionalId);

                assertThat(
                                KafkaTransactionTool.run(
                                        new String[] {
                                            "--action",
                                            "abort",
                                            "--bootstrap-servers",
                                            kafkaContainer.getBootstrapServers(),
                                            "--transactional-id",
                                            transactionalId
                                        }))
                        .isEqualTo(2);

                adminAssert.transactions().extractingIds().doesNotContain(transactionalId);
            }
        }

        @Test
        void testAbortCompletedTransactionKeepsCommittedRecords() throws Exception {
            final String topic = "test-abort-completed";
            final String transactionalId = "testAbortCompleted-target";
            final String data = "committed-data";
            final KafkaCommittable metadata =
                    createLingeringTransaction(topic, transactionalId, data);
            final KafkaTransactionManager manager = new KafkaTransactionManager();
            manager.commitTransaction(
                    kafkaContainer.getBootstrapServers(),
                    transactionalId,
                    metadata.getProducerId(),
                    metadata.getEpoch());
            waitForCommitCompletion(kafkaContainer, transactionalId);

            try (Admin admin =
                    Admin.create(
                            Collections.singletonMap(
                                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                                    kafkaContainer.getBootstrapServers()))) {
                final List<String> ids = List.of(transactionalId);
                final int committedEpoch =
                        admin.describeTransactions(ids)
                                .description(transactionalId)
                                .get()
                                .producerEpoch();
                manager.abortTransaction(kafkaContainer.getBootstrapServers(), transactionalId);
                final TransactionDescription fenced =
                        admin.describeTransactions(ids).description(transactionalId).get();
                assertThat(fenced.producerId()).isEqualTo(metadata.getProducerId());
                assertThat(fenced.producerEpoch()).isGreaterThan(committedEpoch);
            }

            assertThat(consumeRecords(topic, "read_committed")).containsExactly(data);
        }

        @Test
        void testCommitSpecificTransactionOnly() throws Exception {
            // given
            final String topic = "test-commit-isolation";
            final String transactionIdPrefix = "testCommitTarget-";

            // Two ongoing transactions on the SAME topic
            // Target - the one we want to commit
            final String targetTxId = transactionIdPrefix + "target";
            final String targetData = "data-target";
            final KafkaCommittable targetMetadata =
                    createLingeringTransaction(topic, targetTxId, targetData);
            final long targetProducerId = targetMetadata.getProducerId();
            final short targetEpoch = targetMetadata.getEpoch();

            // Neighbor - must remain unaffected
            final String neighborTxId = transactionIdPrefix + "neighbor";
            final String neighborData = "data-neighbor";
            createLingeringTransaction(topic, neighborTxId, neighborData);

            try (KafkaAdminAssert adminAssert = KafkaAdminAssert.assertThat(kafkaContainer)) {
                adminAssert
                        .transactions()
                        .extractingIds()
                        .containsExactlyInAnyOrder(targetTxId, neighborTxId);

                adminAssert
                        .transactions()
                        .extractingStates()
                        .containsEntry(targetTxId, TransactionState.ONGOING)
                        .containsEntry(neighborTxId, TransactionState.ONGOING);
            }
            assertThat(consumeRecords(topic, "read_committed")).isEmpty();
            assertThat(consumeRecords(topic, "read_uncommitted"))
                    .contains(targetData, neighborData);

            // when
            final KafkaTransactionManager kafkaTransactionManager = new KafkaTransactionManager();
            kafkaTransactionManager.commitTransaction(
                    kafkaContainer.getBootstrapServers(),
                    targetTxId,
                    targetProducerId,
                    targetEpoch);
            waitForCommitCompletion(kafkaContainer, targetTxId);

            // then
            try (KafkaAdminAssert adminAssert = KafkaAdminAssert.assertThat(kafkaContainer)) {
                adminAssert
                        .transactions()
                        .extractingStates()
                        .extractingByKey(targetTxId)
                        .isEqualTo(TransactionState.COMPLETE_COMMIT);

                adminAssert
                        .transactions()
                        .extractingStates()
                        .containsEntry(neighborTxId, TransactionState.ONGOING);

                adminAssert
                        .transactions()
                        .extractingIds()
                        .containsExactlyInAnyOrder(targetTxId, neighborTxId);
            }

            // Target Data should now be visible in read_committed
            assertThat(consumeRecords(topic, "read_committed")).contains(targetData);

            // Neighbor Data should STILL be invisible in read_committed
            assertThat(consumeRecords(topic, "read_committed")).doesNotContain(neighborData);
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testCommitPaddedCheckpointId(boolean reuseProducer) throws Exception {
            final String topic = "padded-checkpoint-id";
            final String checkpointId = "  padded-0-1  ";
            final String brokerId = reuseProducer ? checkpointId : checkpointId.trim();
            final KafkaCommittable transaction =
                    createLingeringTransaction(topic, checkpointId, "pending", reuseProducer);
            assertThat(transaction.getTransactionalId()).isEqualTo(checkpointId);
            try (KafkaAdminAssert admin = KafkaAdminAssert.assertThat(kafkaContainer)) {
                admin.transactions()
                        .extractingStates()
                        .containsEntry(brokerId, TransactionState.ONGOING);
            }

            new KafkaTransactionManager()
                    .commitTransaction(
                            kafkaContainer.getBootstrapServers(),
                            transaction.getTransactionalId(),
                            transaction.getProducerId(),
                            transaction.getEpoch());

            waitForCommitCompletion(kafkaContainer, brokerId);
            assertThat(consumeRecords(topic, "read_committed")).containsExactly("pending");
        }

        @Test
        void testCommitSelectsPaddedCheckpointIdByProducerId() throws Exception {
            final String checkpointId = "  shared-0-1  ";
            final String trimmedId = checkpointId.trim();
            final KafkaCommittable fresh =
                    createLingeringTransaction("fresh-producer", checkpointId, "fresh");
            final KafkaCommittable reused =
                    createLingeringTransaction("reused-producer", checkpointId, "reused", true);
            assertThat(fresh.getTransactionalId()).isEqualTo(reused.getTransactionalId());
            assertThat(fresh.getProducerId()).isNotEqualTo(reused.getProducerId());

            final KafkaTransactionManager manager = new KafkaTransactionManager();
            final String brokers = kafkaContainer.getBootstrapServers();
            try (KafkaAdminAssert admin = KafkaAdminAssert.assertThat(kafkaContainer)) {
                assertThatThrownBy(
                                () ->
                                        manager.commitTransaction(
                                                brokers, checkpointId, Long.MAX_VALUE, (short) 0))
                        .hasMessageContaining("commit was not attempted");
                admin.transactions()
                        .extractingStates()
                        .containsEntry(trimmedId, TransactionState.ONGOING)
                        .containsEntry(checkpointId, TransactionState.ONGOING);

                manager.commitTransaction(
                        brokers,
                        fresh.getTransactionalId(),
                        fresh.getProducerId(),
                        fresh.getEpoch());
                waitForCommitCompletion(kafkaContainer, trimmedId);
                admin.transactions()
                        .extractingStates()
                        .containsEntry(checkpointId, TransactionState.ONGOING);

                manager.commitTransaction(
                        brokers,
                        reused.getTransactionalId(),
                        reused.getProducerId(),
                        reused.getEpoch());
                waitForCommitCompletion(kafkaContainer, checkpointId);
            }
            assertThat(consumeRecords("fresh-producer", "read_committed")).containsExactly("fresh");
            assertThat(consumeRecords("reused-producer", "read_committed"))
                    .containsExactly("reused");
        }
    }

    /** Forces the Kafka producer to report a cleanup error. */
    public static class FailingClosePartitioner extends RoundRobinPartitioner {
        @Override
        public void close() {
            throw new IllegalStateException("Partitioner cleanup failed");
        }
    }

    @Nested
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class SavepointRecoveryTests {

        @Container
        private final TestKafkaContainer kafkaContainer =
                createKafkaContainer(KafkaTransactionManagerITCase.class);

        @RegisterExtension
        final MiniClusterExtension miniClusterExtension =
                new MiniClusterExtension(
                        new MiniClusterResourceConfiguration.Builder()
                                .setNumberTaskManagers(1)
                                .setNumberSlotsPerTaskManager(1)
                                .setConfiguration(new Configuration())
                                .build());

        @RegisterExtension
        final SharedObjectsExtension sharedObjects = SharedObjectsExtension.create();

        @TempDir Path tempDir;

        @Test
        void testCommitLingeringTransactionAfterSavepointWithoutSinkCommit(
                @InjectMiniCluster MiniCluster miniCluster,
                @InjectClusterClient ClusterClient<?> clusterClient)
                throws Exception {
            // given
            final String topic = UUID.randomUUID().toString();
            createTestTopic(topic);

            final StreamExecutionEnvironment env =
                    StreamExecutionEnvironment.getExecutionEnvironment(createConfiguration(1));
            env.enableCheckpointing(
                    1_000_000); // some high value only to allow savepoint triggering

            final DataStream<Long> source = createSource(env, 1000);
            final SharedReference<Set<Long>> checkpointedRecords =
                    sharedObjects.add(new ConcurrentSkipListSet<>());
            final SharedReference<List<byte[]>> checkpointCommittables =
                    sharedObjects.add(new CopyOnWriteArrayList<>());

            final String kafkaSinkUid = "kafka-sink-operator-uid";
            final String transactionalIdPrefix = "kafka-sink";

            final KafkaSink<Long> kafkaSink =
                    KafkaSink.<Long>builder()
                            .setBootstrapServers(kafkaContainer.getBootstrapServers())
                            .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                            .setRecordSerializer(
                                    KafkaRecordSerializationSchema.builder()
                                            .setTopic(topic)
                                            .setValueSerializationSchema(new RecordSerializer())
                                            .build())
                            .setTransactionalIdPrefix(transactionalIdPrefix)
                            .build();

            source.map(new RecordFetcher(checkpointedRecords))
                    .sinkTo(new NoCommitKafkaSinkWrapper<>(kafkaSink, checkpointCommittables))
                    .uid(kafkaSinkUid);

            final StreamGraph streamGraph = env.getStreamGraph();
            final JobGraph jobGraph = streamGraph.getJobGraph();

            final JobID jobId = clusterClient.submitJob(jobGraph).get();
            CommonTestUtils.waitForAllTaskRunning(miniCluster, jobId, true);
            CommonTestUtils.waitUntilCondition(
                    () ->
                            listTransactionsForPrefix(transactionalIdPrefix).stream()
                                    .anyMatch(t -> t.state() == TransactionState.ONGOING));

            clusterClient
                    .stopWithSavepoint(
                            jobId, false, tempDir.toUri().toString(), SavepointFormatType.NATIVE)
                    .get();
            assertThat(checkpointedRecords.get()).isNotEmpty();

            // A periodic checkpoint can complete before the savepoint. Recover every committable
            // delivered to the stopped job's committer, including those from earlier checkpoints.
            final SimpleVersionedSerializer<KafkaCommittable> serializer =
                    kafkaSink.getCommittableSerializer();
            final Set<KafkaCommittable> transactions = new HashSet<>();
            for (byte[] bytes : checkpointCommittables.get()) {
                transactions.add(
                        SimpleVersionedSerialization.readVersionAndDeSerialize(serializer, bytes));
            }
            assertThat(transactions).isNotEmpty();

            List<Long> collectedRecords = deserializeValues(drainAllRecordsFromTopic(topic, true));
            // NoCommitKafkaSink should leave all transactions not committed hence collected
            // records should be empty
            assertThat(collectedRecords).isEmpty();

            // when
            final KafkaTransactionManager kafkaTransactionManager = new KafkaTransactionManager();
            for (KafkaCommittable transaction : transactions) {
                kafkaTransactionManager.commitTransaction(
                        kafkaContainer.getBootstrapServers(),
                        transaction.getTransactionalId(),
                        transaction.getProducerId(),
                        transaction.getEpoch());
                waitForCommitCompletion(kafkaContainer, transaction.getTransactionalId());
            }

            // then
            // after committing transactions via the cleanup process, we should finally see the
            // expected records
            collectedRecords = deserializeValues(drainAllRecordsFromTopic(topic, true));
            assertThat(collectedRecords)
                    .containsExactlyInAnyOrderElementsOf(checkpointedRecords.get());
        }

        private void createTestTopic(String topic) throws Exception {
            final Properties adminProps = new Properties();
            adminProps.put("bootstrap.servers", kafkaContainer.getBootstrapServers());
            try (Admin admin = Admin.create(adminProps)) {
                admin.createTopics(
                                Collections.singletonList(
                                        new org.apache.kafka.clients.admin.NewTopic(
                                                topic, 1, (short) 1)))
                        .all()
                        .get();
            }
        }

        private List<ConsumerRecord<byte[], byte[]>> drainAllRecordsFromTopic(
                String topic, boolean committed) {
            final Properties properties = new Properties();
            properties.put("bootstrap.servers", kafkaContainer.getBootstrapServers());
            properties.put("group.id", UUID.randomUUID().toString());
            properties.put("enable.auto.commit", false);
            properties.put("auto.offset.reset", "earliest");
            return KafkaUtil.drainAllRecordsFromTopic(topic, properties, committed);
        }

        private List<TransactionListing> listTransactionsForPrefix(String prefix) throws Exception {
            final Properties adminProps = new Properties();
            adminProps.put("bootstrap.servers", kafkaContainer.getBootstrapServers());

            try (Admin admin = Admin.create(adminProps)) {
                final KafkaFuture<Collection<TransactionListing>> transactionsFuture =
                        admin.listTransactions(new ListTransactionsOptions()).all();
                final Collection<TransactionListing> transactions = transactionsFuture.get();
                return transactions.stream()
                        .filter(t -> t.transactionalId().contains(prefix))
                        .collect(Collectors.toList());
            }
        }

        private Configuration createConfiguration(int parallelism) {
            final Configuration config = new Configuration();
            config.set(CoreOptions.DEFAULT_PARALLELISM, parallelism);
            return config;
        }

        private DataStream<Long> createSource(StreamExecutionEnvironment env, int count) {
            return env.fromSource(
                    new DataGeneratorSource<>(
                            value -> value,
                            count,
                            RateLimiterStrategy.perCheckpoint(10),
                            BasicTypeInfo.LONG_TYPE_INFO),
                    WatermarkStrategy.noWatermarks(),
                    "Generator Source");
        }

        private List<Long> deserializeValues(List<ConsumerRecord<byte[], byte[]>> records) {
            return records.stream()
                    .map(
                            record -> {
                                final ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES);
                                final byte[] value = record.value();
                                buffer.put(value, 0, value.length);
                                buffer.flip();
                                return buffer.getLong();
                            })
                    .collect(Collectors.toList());
        }
    }

    private static void waitForCommitCompletion(
            TestKafkaContainer kafkaContainer, String transactionalId) throws Exception {
        final Properties properties = new Properties();
        properties.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        try (Admin admin = Admin.create(properties)) {
            CommonTestUtils.waitUntilCondition(
                    () ->
                            admin.describeTransactions(Collections.singletonList(transactionalId))
                                            .description(transactionalId)
                                            .get()
                                            .state()
                                    == TransactionState.COMPLETE_COMMIT);
        }
    }

    private static class RecordSerializer implements SerializationSchema<Long> {

        @Override
        public byte[] serialize(Long element) {
            final ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES);
            buffer.putLong(element);
            return buffer.array();
        }
    }

    /**
     * Fetches records that have been successfully checkpointed. It relies on final checkpoints and
     * subsumption to ultimately, emit all records that have been checkpointed.
     *
     * <p>Note that the current implementation only works by operating on a set because on failure,
     * we may end up with duplicate records being added to the {@link #checkpointedRecords}.
     *
     * <p>The fetcher uses three states to manage the records:
     *
     * <ol>
     *   <li>{@link #recordsSinceLastCheckpoint} is used to buffer records between checkpoints.
     *   <li>{@link #snapshottedRecords} is used to store the records that have been checkpointed.
     *   <li>{@link #checkpointedRecords} is used to store snapshottedRecords where the checkpoint
     *       has been acknowledged.
     * </ol>
     *
     * <p>Records are promoted from data structure to the next (e.g. removed from the lower level).
     */
    private static class RecordFetcher
            implements MapFunction<Long, Long>, CheckpointedFunction, CheckpointListener {
        private final SharedReference<Set<Long>> checkpointedRecords;
        private final List<Long> recordsSinceLastCheckpoint = new ArrayList<>();
        private static final ListStateDescriptor<Long> STATE_DESCRIPTOR =
                new ListStateDescriptor<>("committed-records", BasicTypeInfo.LONG_TYPE_INFO);
        private ListState<Long> snapshottedRecords;

        private RecordFetcher(SharedReference<Set<Long>> checkpointedRecords) {
            this.checkpointedRecords = checkpointedRecords;
        }

        @Override
        public Long map(Long value) {
            recordsSinceLastCheckpoint.add(value);
            return value;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            // sync with shared object, this is guaranteed to sync eventually because of final
            // checkpoint
            final ArrayList<Long> committedRecords = new ArrayList<>();
            snapshottedRecords.get().forEach(committedRecords::add);
            checkpointedRecords.get().addAll(committedRecords);
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            LOG.info(
                    "snapshotState {} @ {}", recordsSinceLastCheckpoint, context.getCheckpointId());
            snapshottedRecords.addAll(recordsSinceLastCheckpoint);
            recordsSinceLastCheckpoint.clear();
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            snapshottedRecords = context.getOperatorStateStore().getListState(STATE_DESCRIPTOR);
        }
    }

    /**
     * A Facade (Wrapper) around KafkaSink that intercepts the Committer to prevent actual commits.
     */
    private static class NoCommitKafkaSinkWrapper<IN>
            implements TwoPhaseCommittingStatefulSink<IN, KafkaWriterState, KafkaCommittable> {

        private final KafkaSink<IN> kafkaSink;
        private final SharedReference<List<byte[]>> checkpointCommittables;

        private NoCommitKafkaSinkWrapper(
                KafkaSink<IN> kafkaSink, SharedReference<List<byte[]>> checkpointCommittables) {
            this.kafkaSink = kafkaSink;
            this.checkpointCommittables = checkpointCommittables;
        }

        @Override
        public Committer<KafkaCommittable> createCommitter(CommitterInitContext context) {
            final Committer<KafkaCommittable> delegate = kafkaSink.createCommitter(context);
            final SimpleVersionedSerializer<KafkaCommittable> serializer =
                    getCommittableSerializer();
            return new Committer<KafkaCommittable>() {
                @Override
                public void commit(Collection<CommitRequest<KafkaCommittable>> requests)
                        throws IOException {
                    for (CommitRequest<KafkaCommittable> request : requests) {
                        checkpointCommittables
                                .get()
                                .add(
                                        SimpleVersionedSerialization.writeVersionAndSerialize(
                                                serializer, request.getCommittable()));
                    }
                }

                @Override
                public void close() throws Exception {
                    delegate.close();
                }
            };
        }

        @Override
        public SimpleVersionedSerializer<KafkaCommittable> getCommittableSerializer() {
            return kafkaSink.getCommittableSerializer();
        }

        @Override
        public PrecommittingStatefulSinkWriter<IN, KafkaWriterState, KafkaCommittable> createWriter(
                WriterInitContext context) throws IOException {
            return kafkaSink.createWriter(context);
        }

        @Override
        public PrecommittingStatefulSinkWriter<IN, KafkaWriterState, KafkaCommittable>
                restoreWriter(
                        WriterInitContext context, Collection<KafkaWriterState> recoveredState)
                        throws IOException {
            return kafkaSink.restoreWriter(context, recoveredState);
        }

        @Override
        public SimpleVersionedSerializer<KafkaWriterState> getWriterStateSerializer() {
            return kafkaSink.getWriterStateSerializer();
        }
    }
}
