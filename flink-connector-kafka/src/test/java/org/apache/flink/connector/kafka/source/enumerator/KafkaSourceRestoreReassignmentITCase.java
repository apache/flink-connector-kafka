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

package org.apache.flink.connector.kafka.source.enumerator;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.testutils.KafkaSourceTestEnv;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.Collector;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for reassigning restored KafkaSource splits according to the current
 * parallelism.
 */
@ResourceLock("KafkaTestBase")
public class KafkaSourceRestoreReassignmentITCase {

    private static final String TOPIC_PREFIX = "restore-reassign-topic-";
    private static final int INITIAL_PARTITIONS = 2;
    private static final int FINAL_PARTITIONS = 4;
    private static final int INITIAL_PARALLELISM = 2;
    private static final int FINAL_PARALLELISM = 4;
    private static final int RECORDS_PER_PARTITION = 10;
    private static final int PHASE2_VALUE_OFFSET = 100;
    private static final String JOB_NAME = "restore-reassignment-it";
    private static final String SOURCE_UID = "kafka-source";
    private static final String COLLECTOR_UID = "collector";
    private static final String SINK_UID = "sink";

    private static final List<ReceivedRecord> RECEIVED =
            Collections.synchronizedList(new ArrayList<>());
    private static volatile CountDownLatch latch = new CountDownLatch(1);
    private static volatile boolean latchCountsOldRecords = true;

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(8)
                            .build());

    @BeforeAll
    public static void setup() throws Throwable {
        KafkaSourceTestEnv.setup();
    }

    @AfterAll
    public static void tearDown() throws Exception {
        KafkaSourceTestEnv.tearDown();
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource({"hash, hash", "hash, balanced", "balanced, balanced"})
    public void testSplitsAreReassignedAfterParallelismAndPartitionChange(
            String initialStrategy, String finalStrategy, @TempDir Path savepointsDir)
            throws Throwable {
        final String topic = TOPIC_PREFIX + initialStrategy + "-" + finalStrategy;
        final List<ReceivedRecord> phase2Received =
                runRestore(savepointsDir, topic, initialStrategy, finalStrategy, SOURCE_UID);

        // Every record is kept, so a replay of the records consumed before the savepoint fails
        // the size and value assertions below.
        final Map<Integer, List<ReceivedRecord>> recordsByPartition =
                phase2Received.stream().collect(Collectors.groupingBy(record -> record.partition));
        assertThat(recordsByPartition.keySet()).containsExactlyInAnyOrder(0, 1, 2, 3);

        final Set<Integer> owners = new HashSet<>();
        for (int partition = 0; partition < FINAL_PARTITIONS; partition++) {
            final List<ReceivedRecord> records = recordsByPartition.get(partition);
            assertThat(
                            records.stream()
                                    .map(record -> record.value)
                                    .sorted()
                                    .collect(Collectors.toList()))
                    .as("Records of partition %s", partition)
                    .containsExactlyElementsOf(
                            expectedValues(PHASE2_VALUE_OFFSET, RECORDS_PER_PARTITION));

            final Set<Integer> subtasks =
                    records.stream().map(record -> record.subtask).collect(Collectors.toSet());
            assertThat(subtasks)
                    .as("Partition %s should be consumed by exactly one subtask", partition)
                    .hasSize(1);
            final int subtask = subtasks.iterator().next();
            assertThat(subtask)
                    .as("Owner of partition %s", partition)
                    .isEqualTo(expectedOwner(finalStrategy, topic, partition));
            owners.add(subtask);
        }
        // With 4 partitions and parallelism 4, every subtask owns exactly one partition.
        assertThat(owners).hasSize(FINAL_PARALLELISM);
    }

    /**
     * Control case: restoring without the source state reads the old partitions from the earliest
     * offset again. This shows that the collector observes a replay of the old records.
     */
    @Test
    public void testDroppedSourceStateReplaysOldRecords(@TempDir Path savepointsDir)
            throws Throwable {
        final String topic = TOPIC_PREFIX + "control";
        final List<ReceivedRecord> phase2Received =
                runRestore(savepointsDir, topic, "hash", "hash", SOURCE_UID + "-without-state");

        final Set<Integer> replayedPartitions =
                phase2Received.stream()
                        .filter(record -> record.value < PHASE2_VALUE_OFFSET)
                        .map(record -> record.partition)
                        .collect(Collectors.toSet());
        assertThat(replayedPartitions).containsExactlyInAnyOrder(0, 1);
    }

    /**
     * Consumes two partitions with two readers, stops with a savepoint, grows the topic to four
     * partitions and restores with four readers. Returns every record received after the restore.
     */
    private static List<ReceivedRecord> runRestore(
            Path savepointsDir,
            String topic,
            String initialStrategy,
            String finalStrategy,
            String restoredSourceUid)
            throws Throwable {
        KafkaSourceTestEnv.createTestTopic(topic, INITIAL_PARTITIONS, 1);

        // Phase 1: two partitions, two readers.
        final List<ProducerRecord<String, Integer>> phase1Records = new ArrayList<>();
        for (int partition = 0; partition < INITIAL_PARTITIONS; partition++) {
            for (int i = 0; i < RECORDS_PER_PARTITION; i++) {
                phase1Records.add(new ProducerRecord<>(topic, partition, "key", i));
            }
        }
        KafkaSourceTestEnv.produceToKafka(phase1Records);

        final String groupId = "restore-reassignment-it-" + UUID.randomUUID();
        resetCollector(INITIAL_PARTITIONS * RECORDS_PER_PARTITION);

        final Configuration stage1Config = new Configuration();
        stage1Config.set(TaskManagerOptions.NUM_TASK_SLOTS, 8);
        stage1Config.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        stage1Config.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                savepointsDir.resolve("checkpoints").toUri().toString());
        stage1Config.set(
                CheckpointingOptions.SAVEPOINT_DIRECTORY,
                savepointsDir.resolve("savepoints").toUri().toString());
        stage1Config.set(RestartStrategyOptions.RESTART_STRATEGY, "disable");

        final StreamExecutionEnvironment env1 =
                StreamExecutionEnvironment.getExecutionEnvironment(stage1Config);
        env1.setParallelism(INITIAL_PARALLELISM);
        env1.enableCheckpointing(60_000L, CheckpointingMode.EXACTLY_ONCE);
        env1.fromSource(
                        buildSource(topic, groupId, false, initialStrategy),
                        WatermarkStrategy.noWatermarks(),
                        SOURCE_UID)
                .uid(SOURCE_UID)
                .process(new CollectingFunction())
                .uid(COLLECTOR_UID)
                .sinkTo(new DiscardingSink<>())
                .uid(SINK_UID);

        final JobClient jobClient1 = env1.executeAsync(JOB_NAME);
        assertThat(latch.await(120, TimeUnit.SECONDS))
                .as("Timed out waiting for the initial job to consume all records")
                .isTrue();
        final String savepointPath =
                jobClient1
                        .stopWithSavepoint(
                                false,
                                savepointsDir.resolve("savepoint").toUri().toString(),
                                SavepointFormatType.CANONICAL)
                        .get(120, TimeUnit.SECONDS);
        assertThat(savepointPath).isNotEmpty();

        // Add two new partitions and write records to all four partitions.
        try (AdminClient adminClient = KafkaSourceTestEnv.getAdminClient()) {
            adminClient
                    .createPartitions(
                            Collections.singletonMap(
                                    topic, NewPartitions.increaseTo(FINAL_PARTITIONS)))
                    .all()
                    .get(30, TimeUnit.SECONDS);
            waitUntilPartitionCount(adminClient, topic, FINAL_PARTITIONS);
        }

        final List<ProducerRecord<String, Integer>> phase2Records = new ArrayList<>();
        for (int partition = 0; partition < FINAL_PARTITIONS; partition++) {
            for (int i = 0; i < RECORDS_PER_PARTITION; i++) {
                phase2Records.add(
                        new ProducerRecord<>(topic, partition, "key", PHASE2_VALUE_OFFSET + i));
            }
        }
        KafkaSourceTestEnv.produceToKafka(phase2Records);

        // Phase 2: restore from the savepoint with a higher parallelism. The latch only counts
        // the new records. Old records would be replayed first within each partition, so they
        // are collected before the latch is released.
        resetCollector(FINAL_PARTITIONS * RECORDS_PER_PARTITION);

        final Configuration stage2Config = new Configuration();
        stage2Config.set(StateRecoveryOptions.SAVEPOINT_PATH, savepointPath);
        stage2Config.set(StateRecoveryOptions.SAVEPOINT_IGNORE_UNCLAIMED_STATE, true);
        stage2Config.set(TaskManagerOptions.NUM_TASK_SLOTS, 8);
        stage2Config.set(RestartStrategyOptions.RESTART_STRATEGY, "disable");

        final StreamExecutionEnvironment env2 =
                StreamExecutionEnvironment.getExecutionEnvironment(stage2Config);
        env2.setParallelism(FINAL_PARALLELISM);
        env2.fromSource(
                        buildSource(topic, groupId, true, finalStrategy),
                        WatermarkStrategy.noWatermarks(),
                        restoredSourceUid)
                .uid(restoredSourceUid)
                .process(new CollectingFunction())
                .uid(COLLECTOR_UID)
                .sinkTo(new DiscardingSink<>())
                .uid(SINK_UID);

        final JobClient jobClient2 = env2.executeAsync(JOB_NAME);
        try {
            assertThat(latch.await(120, TimeUnit.SECONDS))
                    .as("Timed out waiting for the restored job to consume all new records")
                    .isTrue();
        } finally {
            try {
                jobClient2.cancel().get(30, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                // The job might have been cancelled already.
            }
            waitUntilTerminal(jobClient2);
        }
        synchronized (RECEIVED) {
            return new ArrayList<>(RECEIVED);
        }
    }

    private static int expectedOwner(String strategy, String topic, int partition) {
        // Balanced sorts the partitions of the single topic and assigns them round-robin.
        return "balanced".equals(strategy)
                ? partition % FINAL_PARALLELISM
                : KafkaSourceEnumerator.getSplitOwner(
                        new TopicPartition(topic, partition), FINAL_PARALLELISM);
    }

    private static KafkaSource<PartitionedRecord> buildSource(
            String topic, String groupId, boolean periodicDiscovery, String strategy) {
        final KafkaSourceBuilder<PartitionedRecord> builder =
                KafkaSource.<PartitionedRecord>builder()
                        .setBootstrapServers(KafkaSourceTestEnv.brokerConnectionStrings)
                        .setGroupId(groupId)
                        .setTopics(topic)
                        .setProperty(KafkaSourceOptions.SPLIT_ASSIGNMENT_STRATEGY.key(), strategy)
                        .setDeserializer(new PartitionedRecordDeserializationSchema())
                        .setStartingOffsets(OffsetsInitializer.earliest());
        if (periodicDiscovery) {
            builder.setProperty(KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS.key(), "200");
        }
        return builder.build();
    }

    private static void resetCollector(int expectedRecords) {
        RECEIVED.clear();
        latchCountsOldRecords = expectedRecords == INITIAL_PARTITIONS * RECORDS_PER_PARTITION;
        latch = new CountDownLatch(expectedRecords);
    }

    private static List<Integer> expectedValues(int offset, int count) {
        final List<Integer> values = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            values.add(offset + i);
        }
        return values;
    }

    private static void waitUntilPartitionCount(
            AdminClient adminClient, String topic, int expectedPartitions) throws Exception {
        final long deadline = System.currentTimeMillis() + 30_000L;
        int partitionCount = 0;
        while (System.currentTimeMillis() < deadline) {
            partitionCount =
                    adminClient
                            .describeTopics(Collections.singletonList(topic))
                            .allTopicNames()
                            .get(10, TimeUnit.SECONDS)
                            .get(topic)
                            .partitions()
                            .size();
            if (partitionCount >= expectedPartitions) {
                break;
            }
            Thread.sleep(100L);
        }
        assertThat(partitionCount).isEqualTo(expectedPartitions);
    }

    private static void waitUntilTerminal(JobClient jobClient) {
        final long deadline = System.currentTimeMillis() + 30_000L;
        while (System.currentTimeMillis() < deadline) {
            try {
                final JobStatus status = jobClient.getJobStatus().get(10, TimeUnit.SECONDS);
                if (status.isGloballyTerminalState()) {
                    return;
                }
            } catch (Exception e) {
                // The per-job MiniCluster may already be shut down after the job is cancelled.
                return;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private static final class CollectingFunction
            extends ProcessFunction<PartitionedRecord, PartitionedRecord> {

        private static final long serialVersionUID = 1L;

        @Override
        public void processElement(
                PartitionedRecord value, Context ctx, Collector<PartitionedRecord> out) {
            final int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            RECEIVED.add(new ReceivedRecord(subtask, value.partition, value.value));
            // Phase 1 only produces old records; phase 2 waits for the new records alone.
            if (latchCountsOldRecords || value.value >= PHASE2_VALUE_OFFSET) {
                latch.countDown();
            }
        }
    }

    private static class PartitionedRecordDeserializationSchema
            implements KafkaRecordDeserializationSchema<PartitionedRecord> {

        private static final long serialVersionUID = 1L;

        private transient IntegerDeserializer deserializer;

        @Override
        public void deserialize(
                ConsumerRecord<byte[], byte[]> record, Collector<PartitionedRecord> out)
                throws IOException {
            if (deserializer == null) {
                deserializer = new IntegerDeserializer();
            }
            out.collect(
                    new PartitionedRecord(
                            record.partition(),
                            deserializer.deserialize(record.topic(), record.value())));
        }

        @Override
        public TypeInformation<PartitionedRecord> getProducedType() {
            return TypeInformation.of(PartitionedRecord.class);
        }
    }

    /** A record of a Kafka partition together with its value. */
    public static class PartitionedRecord implements Serializable {

        private static final long serialVersionUID = 1L;

        public int partition;
        public int value;

        public PartitionedRecord() {}

        public PartitionedRecord(int partition, int value) {
            this.partition = partition;
            this.value = value;
        }
    }

    private static final class ReceivedRecord {

        private final int subtask;
        private final int partition;
        private final int value;

        private ReceivedRecord(int subtask, int partition, int value) {
            this.subtask = subtask;
            this.partition = partition;
            this.value = value;
        }
    }
}
