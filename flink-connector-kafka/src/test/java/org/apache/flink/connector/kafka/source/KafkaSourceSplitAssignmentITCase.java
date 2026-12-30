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

package org.apache.flink.connector.kafka.source;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.enumerator.KafkaSourceEnumerator;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.testutils.KafkaSourceTestEnv;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.metrics.Metric;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.metrics.scope.ScopeFormat;
import org.apache.flink.runtime.testutils.InMemoryReporter;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics.CURRENT_OFFSET_METRIC_GAUGE;
import static org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics.PARTITION_GROUP;
import static org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics.TOPIC_GROUP;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for {@code scan.split-assigner} through the DataStream and SQL APIs.
 *
 * <p>The reader that owns a partition is read from the subtask index of the per-partition offset
 * metrics.
 */
@ResourceLock("KafkaTestBase")
class KafkaSourceSplitAssignmentITCase {

    private static final int PARALLELISM = 4;
    private static final int PARTITIONS_PER_TOPIC = 2;
    private static final int RECORDS_PER_PARTITION = 5;

    /**
     * Both topic names map to the same start reader under the 'hash' assigner with four readers, so
     * 'hash' puts partition i of each topic on the same reader and leaves two readers idle.
     */
    private static final List<String> TOPICS =
            Arrays.asList("split-assignment-it-1", "split-assignment-it-5");

    private static final InMemoryReporter REPORTER = InMemoryReporter.createWithRetainedMetrics();

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(PARALLELISM)
                            .setConfiguration(REPORTER.addToConfiguration(new Configuration()))
                            .build());

    @BeforeAll
    static void setup() throws Throwable {
        KafkaSourceTestEnv.setup();
        final List<ProducerRecord<String, Integer>> records = new ArrayList<>();
        for (String topic : TOPICS) {
            KafkaSourceTestEnv.createTestTopic(topic, PARTITIONS_PER_TOPIC, 1);
            for (int partition = 0; partition < PARTITIONS_PER_TOPIC; partition++) {
                for (int i = 0; i < RECORDS_PER_PARTITION; i++) {
                    records.add(new ProducerRecord<>(topic, partition, "key", i));
                }
            }
        }
        KafkaSourceTestEnv.produceToKafka(records);
    }

    @AfterAll
    static void tearDown() throws Exception {
        KafkaSourceTestEnv.tearDown();
        REPORTER.close();
    }

    @ParameterizedTest(name = "assignerType: {0}")
    @ValueSource(strings = {"hash", "round-robin"})
    void testDataStreamSource(String assignerType) throws Exception {
        final KafkaSource<Integer> source =
                KafkaSource.<Integer>builder()
                        .setBootstrapServers(KafkaSourceTestEnv.brokerConnectionStrings)
                        .setGroupId(newGroupId())
                        .setTopics(TOPICS)
                        .setStartingOffsets(OffsetsInitializer.earliest())
                        .setBounded(OffsetsInitializer.latest())
                        .setDeserializer(
                                KafkaRecordDeserializationSchema.valueOnly(
                                        IntegerDeserializer.class))
                        .setProperty(KafkaSourceOptions.SPLIT_ASSIGNER.key(), assignerType)
                        .build();

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(PARALLELISM);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source")
                .sinkTo(new DiscardingSink<>());

        final JobClient jobClient = env.executeAsync("split-assignment-datastream-" + assignerType);
        jobClient.getJobExecutionResult().get();

        assertAssignment(assignerType, jobClient.getJobID());
    }

    @ParameterizedTest(name = "assignerType: {0}")
    @ValueSource(strings = {"hash", "round-robin"})
    void testKafkaTableSource(String assignerType) throws Exception {
        final StreamTableEnvironment tEnv =
                StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment());
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE kafka_source (\n"
                                + "  `v` BYTES\n"
                                + ") WITH (\n"
                                + "  'connector' = 'kafka',\n"
                                + "  'topic' = '%s',\n"
                                + "  'properties.bootstrap.servers' = '%s',\n"
                                + "  'properties.group.id' = '%s',\n"
                                + "  'scan.startup.mode' = 'earliest-offset',\n"
                                + "  'scan.bounded.mode' = 'latest-offset',\n"
                                + "  'scan.parallelism' = '%d',\n"
                                + "  'value.format' = 'raw',\n"
                                + "  'scan.split-assigner' = '%s'\n"
                                + ")",
                        String.join(";", TOPICS),
                        KafkaSourceTestEnv.brokerConnectionStrings,
                        newGroupId(),
                        PARALLELISM,
                        assignerType));
        tEnv.executeSql("CREATE TABLE sink (`v` BYTES) WITH ('connector' = 'blackhole')");

        assertAssignment(
                assignerType, runToCompletion(tEnv, "INSERT INTO sink SELECT * FROM kafka_source"));
    }

    @ParameterizedTest(name = "assignerType: {0}")
    @ValueSource(strings = {"hash", "round-robin"})
    void testUpsertKafkaTableSource(String assignerType) throws Exception {
        final StreamTableEnvironment tEnv =
                StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment());
        tEnv.executeSql(
                String.format(
                        "CREATE TABLE upsert_source (\n"
                                + "  `k` STRING,\n"
                                + "  `v` BYTES,\n"
                                + "  PRIMARY KEY (`k`) NOT ENFORCED\n"
                                + ") WITH (\n"
                                + "  'connector' = 'upsert-kafka',\n"
                                + "  'topic' = '%s',\n"
                                + "  'properties.bootstrap.servers' = '%s',\n"
                                + "  'properties.group.id' = '%s',\n"
                                + "  'scan.bounded.mode' = 'latest-offset',\n"
                                + "  'scan.parallelism' = '%d',\n"
                                + "  'key.format' = 'raw',\n"
                                + "  'value.format' = 'raw',\n"
                                + "  'value.fields-include' = 'EXCEPT_KEY',\n"
                                + "  'scan.split-assigner' = '%s'\n"
                                + ")",
                        String.join(";", TOPICS),
                        KafkaSourceTestEnv.brokerConnectionStrings,
                        newGroupId(),
                        PARALLELISM,
                        assignerType));
        tEnv.executeSql(
                "CREATE TABLE sink (`k` STRING, `v` BYTES) WITH ('connector' = 'blackhole')");

        assertAssignment(
                assignerType,
                runToCompletion(tEnv, "INSERT INTO sink SELECT * FROM upsert_source"));
    }

    private static JobID runToCompletion(StreamTableEnvironment tEnv, String statement)
            throws Exception {
        final TableResult result = tEnv.executeSql(statement);
        final JobID jobId =
                result.getJobClient().orElseThrow(IllegalStateException::new).getJobID();
        result.await();
        return jobId;
    }

    private static void assertAssignment(String assignerType, JobID jobId) {
        final Map<TopicPartition, Integer> owners = partitionOwners(jobId);
        assertThat(owners).isEqualTo(expectedOwners(assignerType));

        final Map<Integer, Long> partitionsPerReader =
                owners.values().stream()
                        .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        if ("round-robin".equals(assignerType)) {
            assertThat(partitionsPerReader)
                    .hasSize(PARALLELISM)
                    .allSatisfy((reader, count) -> assertThat(count).isEqualTo(1L));
        } else {
            // Guards the topic names: both topics start at the same reader.
            assertThat(partitionsPerReader)
                    .hasSize(PARTITIONS_PER_TOPIC)
                    .allSatisfy((reader, count) -> assertThat(count).isEqualTo(2L));
        }
    }

    private static Map<TopicPartition, Integer> expectedOwners(String assignerType) {
        final List<TopicPartition> partitions = new ArrayList<>();
        TOPICS.stream()
                .sorted()
                .forEach(
                        topic -> {
                            for (int p = 0; p < PARTITIONS_PER_TOPIC; p++) {
                                partitions.add(new TopicPartition(topic, p));
                            }
                        });
        final Map<TopicPartition, Integer> expected = new HashMap<>();
        for (int i = 0; i < partitions.size(); i++) {
            final TopicPartition partition = partitions.get(i);
            expected.put(
                    partition,
                    "round-robin".equals(assignerType)
                            ? i % PARALLELISM
                            : KafkaSourceEnumerator.getSplitOwner(partition, PARALLELISM));
        }
        return expected;
    }

    /** Reads the reader of each partition from the per-partition offset metrics of the job. */
    private static Map<TopicPartition, Integer> partitionOwners(JobID jobId) {
        final String topicVariable = ScopeFormat.asVariable(TOPIC_GROUP);
        final String partitionVariable = ScopeFormat.asVariable(PARTITION_GROUP);
        final Map<TopicPartition, Integer> owners = new HashMap<>();
        for (Map.Entry<MetricGroup, Map<String, Metric>> entry :
                REPORTER.getMetricsByGroup().entrySet()) {
            final Map<String, String> variables = entry.getKey().getAllVariables();
            if (!entry.getValue().containsKey(CURRENT_OFFSET_METRIC_GAUGE)
                    || !jobId.toString().equals(variables.get(ScopeFormat.SCOPE_JOB_ID))
                    || !TOPICS.contains(variables.get(topicVariable))) {
                continue;
            }
            final TopicPartition partition =
                    new TopicPartition(
                            variables.get(topicVariable),
                            Integer.parseInt(variables.get(partitionVariable)));
            final Integer previous =
                    owners.put(
                            partition,
                            Integer.parseInt(variables.get(ScopeFormat.SCOPE_TASK_SUBTASK_INDEX)));
            assertThat(previous).as("%s is assigned to more than one reader", partition).isNull();
        }
        return owners;
    }

    private static String newGroupId() {
        return "split-assignment-it-" + UUID.randomUUID();
    }
}
