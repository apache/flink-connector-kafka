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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.flink.connector.kafka.sink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.TypeSerializerSingleton;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource.NumberSequenceSplit;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiter;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.kafka.sink.internal.KafkaCommitter;
import org.apache.flink.connector.kafka.sink.internal.TransactionalIdFactory;
import org.apache.flink.connector.kafka.testutils.KafkaUtil;
import org.apache.flink.connector.kafka.testutils.TestKafkaContainer;
import org.apache.flink.connector.kafka.util.AdminUtils;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.InjectMiniCluster;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.testutils.junit.SharedObjectsExtension;
import org.apache.flink.testutils.junit.SharedReference;
import org.apache.flink.util.IOUtils;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TransactionListing;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.flink.configuration.StateRecoveryOptions.SAVEPOINT_PATH;
import static org.apache.flink.util.Preconditions.checkState;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Exercises transactional id reuse across checkpoint recovery with a real sink pipeline.
 *
 * <p>C1 completes and commits its transactions. C2's asynchronous snapshot is blocked rather than
 * failed so processing can continue through C3, which precommits transactions reusing C1's
 * transactional ids, while C1 remains the latest completed checkpoint. The job is then cancelled
 * and restored from C1 at parallelism 1 with the same operator identities, in three variants: with
 * the same transactional id prefix, with a new prefix, and after a downscale from parallelism 2.
 *
 * <p>This exercises the recovery fencing scenario handled by {@link KafkaCommitter#commit}. The
 * restored job must replay the uncheckpointed records and successfully commit new transactions
 * without losing or duplicating records. The first checkpoint after restoration must make the
 * replayed records visible to {@code read_committed} consumers; an abandoned transaction under a
 * reused transactional id must not block that output. After a prefix change or a downscale, no
 * restored writer takes over some of C3's transactional ids, so only the abort at recovery ends
 * those transactions.
 */
@Testcontainers
class KafkaSinkRecoveryITCase {
    private static final long TIMEOUT_SECONDS = 60;

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    @Container
    static final TestKafkaContainer KAFKA =
            KafkaUtil.createKafkaContainer(KafkaSinkRecoveryITCase.class);

    @RegisterExtension final SharedObjectsExtension sharedObjects = SharedObjectsExtension.create();

    private final List<AutoCloseable> cleanupActions = new ArrayList<>();

    @AfterEach
    void tearDown() throws Throwable {
        cleanupActions.add(KafkaUtil::checkProducerLeak);
        IOUtils.closeAll(cleanupActions, Throwable.class);
    }

    @Test
    void recoversPooledTransactionsWithoutLosingNewRecords(
            @TempDir Path checkpointDirectory, @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        final String transactionalIdPrefix = "pooling-" + UUID.randomUUID();
        runPooledRecoveryScenario(
                checkpointDirectory, miniCluster, 1, transactionalIdPrefix, transactionalIdPrefix);
    }

    @Test
    void recoversPooledTransactionsAfterPrefixChangeWithoutBlockingNewRecords(
            @TempDir Path checkpointDirectory, @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        runPooledRecoveryScenario(
                checkpointDirectory,
                miniCluster,
                1,
                "pooling-" + UUID.randomUUID(),
                "pooling-recovered-" + UUID.randomUUID());
    }

    @Test
    void recoversPooledTransactionsAfterDownscaleWithoutBlockingNewRecords(
            @TempDir Path checkpointDirectory, @InjectMiniCluster MiniCluster miniCluster)
            throws Exception {
        final String transactionalIdPrefix = "pooling-" + UUID.randomUUID();
        runPooledRecoveryScenario(
                checkpointDirectory, miniCluster, 2, transactionalIdPrefix, transactionalIdPrefix);
    }

    /**
     * Runs a recovery scenario where C1 commits, C2 blocks async snapshot, C3 reuses C1's
     * transactional ids, and the job restores C1 at parallelism 1 (with optional prefix change or
     * downscaling).
     */
    private void runPooledRecoveryScenario(
            Path checkpointDirectory,
            MiniCluster miniCluster,
            int originalParallelism,
            String originalPrefix,
            String recoveredPrefix)
            throws Exception {
        final String topic = "pooling-recovery-" + UUID.randomUUID();
        final Properties kafkaProperties = kafkaProperties();
        KafkaUtil.createNewTopicAndWaitForPartitionAssignment(topic, 1, 1, kafkaProperties);
        cleanupActions.add(
                () -> {
                    try (AdminClient admin = AdminClient.create(kafkaProperties)) {
                        admin.deleteTopics(Collections.singleton(topic))
                                .all()
                                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    }
                });

        final SharedReference<PipelineControls> originalControls =
                sharedObjects.add(PipelineControls.blockingSnapshotsAfterFirstCheckpoint());
        final SharedReference<PipelineControls> recoveredControls =
                sharedObjects.add(PipelineControls.withoutSnapshotBlocking());
        final JobClient original =
                startJob(
                        topic,
                        originalPrefix,
                        checkpointDirectory,
                        originalControls,
                        null,
                        originalParallelism);

        long nextValue = 0L;
        final List<Long> expectedAfterC1 = new ArrayList<>();
        for (int i = 0; i < originalParallelism; i++) {
            emit(originalControls, nextValue);
            expectedAfterC1.add(nextValue++);
        }
        final String checkpointOnePath =
                miniCluster
                        .triggerCheckpoint(original.getJobID())
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        final long checkpointOneId =
                awaitCheckpointId(
                        originalControls.get().snapshottedCheckpoints, originalParallelism);
        final boolean strictOrder = originalParallelism == 1;
        awaitCommittedRecords(topic, expectedAfterC1, strictOrder);

        // C1's completed transactions are returned to the pool at C2 via the chained committer.
        for (int i = 0; i < originalParallelism; i++) {
            emit(originalControls, nextValue++);
        }
        final CompletableFuture<String> checkpointTwo =
                miniCluster.triggerCheckpoint(original.getJobID());
        final long checkpointTwoId =
                awaitCheckpointId(originalControls.get().blockedCheckpoints, originalParallelism);
        assertThat(checkpointTwoId).isGreaterThan(checkpointOneId);
        assertThat(
                        awaitCheckpointId(
                                originalControls.get().snapshottedCheckpoints, originalParallelism))
                .isEqualTo(checkpointTwoId);
        assertThat(checkpointTwo).isNotDone();

        // C3 precommits transactions reusing C1's transactional ids.
        for (int i = 0; i < originalParallelism; i++) {
            emit(originalControls, nextValue++);
        }
        final CompletableFuture<String> checkpointThree =
                miniCluster.triggerCheckpoint(original.getJobID());
        final long checkpointThreeId =
                awaitCheckpointId(
                        originalControls.get().snapshottedCheckpoints, originalParallelism);
        // C2 can occupy the only async snapshot worker. The next records prove that C3
        // finished its entire synchronous phase, including the sink precommit on all subtasks.
        for (int i = 0; i < originalParallelism; i++) {
            emit(originalControls, nextValue++);
        }
        assertThat(checkpointThreeId).isGreaterThan(checkpointTwoId);
        assertThat(checkpointTwo).isNotDone();
        assertThat(checkpointThree).isNotDone();

        final List<String> expectedReusedIds =
                IntStream.range(0, originalParallelism)
                        .mapToObj(
                                subtask ->
                                        TransactionalIdFactory.buildTransactionalId(
                                                originalPrefix, subtask, 0))
                        .collect(Collectors.toList());
        try (AdminClient admin = AdminClient.create(kafkaProperties)) {
            assertThat(AdminUtils.getOpenTransactionsForTopics(admin, Collections.singleton(topic)))
                    .extracting(TransactionListing::transactionalId)
                    .as("C3 reused C1's transactional ids before recovery")
                    .containsAll(expectedReusedIds);
        }

        cancelAndWait(original, originalControls.get());
        assertThat(checkpointTwo).failsWithin(Duration.ofSeconds(TIMEOUT_SECONDS));
        assertThat(checkpointThree).failsWithin(Duration.ofSeconds(TIMEOUT_SECONDS));

        // Restore C1 at parallelism 1, preserving operator identities across prefix change or
        // downscaling.
        final JobClient recovered =
                startJob(
                        topic,
                        recoveredPrefix,
                        checkpointDirectory,
                        recoveredControls,
                        checkpointOnePath,
                        1);
        long recoveredNextValue = originalParallelism;
        final List<Long> expectedAfterRecoveryC1 = new ArrayList<>(expectedAfterC1);
        for (int i = 0; i < originalParallelism; i++) {
            emit(recoveredControls, recoveredNextValue);
            expectedAfterRecoveryC1.add(recoveredNextValue++);
        }
        miniCluster.triggerCheckpoint(recovered.getJobID()).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        awaitCommittedRecords(topic, expectedAfterRecoveryC1, strictOrder);
        try (AdminClient admin = AdminClient.create(kafkaProperties)) {
            assertThat(AdminUtils.getOpenTransactionsForTopics(admin, Collections.singleton(topic)))
                    .as("all lingering transactions were aborted on recovery")
                    .isEmpty();
        }

        final List<Long> expectedFinal = new ArrayList<>(expectedAfterRecoveryC1);
        for (int i = 0; i < 2 * originalParallelism; i++) {
            emit(recoveredControls, recoveredNextValue);
            expectedFinal.add(recoveredNextValue++);
        }
        miniCluster.triggerCheckpoint(recovered.getJobID()).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        awaitCommittedRecords(topic, expectedFinal, strictOrder);
        cancelAndWait(recovered, recoveredControls.get());

        final List<Long> records =
                KafkaUtil.drainAllRecordsFromTopic(topic, kafkaProperties, true).stream()
                        .map(KafkaSinkRecoveryITCase::decodeRecord)
                        .collect(Collectors.toList());
        if (strictOrder) {
            assertThat(records).containsExactlyElementsOf(expectedFinal);
        } else {
            assertThat(records).containsExactlyInAnyOrderElementsOf(expectedFinal);
        }
    }

    private JobClient startJob(
            String topic,
            String transactionalIdPrefix,
            Path checkpointDirectory,
            SharedReference<PipelineControls> controls,
            @Nullable String restorePath,
            int sinkParallelism)
            throws Exception {
        final Configuration configuration = new Configuration();
        configuration.set(CoreOptions.DEFAULT_PARALLELISM, 1);
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "disable");
        configuration.set(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDirectory.toUri().toString());
        configuration.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        if (restorePath != null) {
            configuration.set(SAVEPOINT_PATH, restorePath);
        }
        final StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        // Keep operator chaining enabled (chained = true) so KafkaSink's writer and committer
        // share the same task mailbox: notifyCheckpointComplete(1) runs before snapshotState(2)
        // and deterministically releases C1's transactional IDs via the backchannel for C3 reuse.
        // Long.MAX_VALUE disables periodic scheduling while allowing manual checkpoints.
        environment.enableCheckpointing(Long.MAX_VALUE);
        environment.getCheckpointConfig().setMaxConcurrentCheckpoints(2);

        final DataGeneratorSource<Long> source =
                new DataGeneratorSource<>(
                        value -> {
                            controls.get().emittedRecords.add(value);
                            return value;
                        },
                        Long.MAX_VALUE,
                        parallelism -> new PermitRateLimiter(controls),
                        BasicTypeInfo.LONG_TYPE_INFO);
        DataStream<Long> stream =
                environment
                        .fromSource(source, WatermarkStrategy.noWatermarks(), "controlled source")
                        .uid("source")
                        .setParallelism(1);
        if (sinkParallelism > 1) {
            stream =
                    stream.partitionCustom(
                            (Long value, int numPartitions) -> (int) (value % numPartitions),
                            value -> value);
        }
        stream.map(new CheckpointGate(controls))
                .uid("checkpoint-gate")
                .setParallelism(sinkParallelism)
                .sinkTo(
                        KafkaSink.<Long>builder()
                                .setBootstrapServers(KAFKA.getBootstrapServers())
                                .setTransactionalIdPrefix(transactionalIdPrefix)
                                .setTransactionNamingStrategy(TransactionNamingStrategy.POOLING)
                                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                                .setRecordSerializer(
                                        KafkaRecordSerializationSchema.builder()
                                                .setTopic(topic)
                                                .setValueSerializationSchema(
                                                        new RecordSerializer(controls))
                                                .build())
                                .build())
                .uid("kafka-sink")
                .setParallelism(sinkParallelism);
        final JobClient job = environment.executeAsync("pooled transaction recovery");
        cleanupActions.add(0, () -> cancelAndWait(job, controls.get()));
        return job;
    }

    private static void emit(SharedReference<PipelineControls> controls, long expectedValue)
            throws InterruptedException {
        controls.get().allowRecord();
        assertThat(controls.get().emittedRecords.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .as("next record from the checkpointed source")
                .isEqualTo(expectedValue);
        assertThat(controls.get().processedRecords.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .as("next record reached the checkpoint gate")
                .isEqualTo(expectedValue);
        assertThat(controls.get().writtenRecords.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .as("next record reached the Kafka writer")
                .isEqualTo(expectedValue);
    }

    private static long awaitCheckpointId(BlockingQueue<Long> checkpoints, int expectedSubtasks)
            throws InterruptedException {
        Long checkpointId = null;
        for (int i = 0; i < expectedSubtasks; i++) {
            final Long nextCheckpointId = checkpoints.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertThat(nextCheckpointId).as("checkpoint reached the test gate").isNotNull();
            if (checkpointId == null) {
                checkpointId = nextCheckpointId;
            } else {
                assertThat(nextCheckpointId)
                        .as("all subtasks reached the same checkpoint")
                        .isEqualTo(checkpointId);
            }
        }
        return checkpointId;
    }

    private static void cancelAndWait(JobClient job, PipelineControls controls) throws Exception {
        try {
            try {
                job.cancel().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (ExecutionException cancellationFailure) {
                // Cancellation may be rejected for a terminal job. Ignore that rejection so
                // cleanup does not obscure an earlier test failure.
                if (!job.getJobStatus()
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .isGloballyTerminalState()) {
                    throw cancellationFailure;
                }
            }
            job.getJobExecutionResult()
                    .handle((result, failure) -> null)
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            // Cancellation interrupts blocked snapshots. Release the gate here
            // in case cancellation fails.
            controls.releaseCheckpointGates.countDown();
        }
    }

    private static void awaitCommittedRecords(
            String topic, List<Long> expected, boolean strictOrder) {
        final Properties properties = kafkaProperties();
        properties.put("key.deserializer", ByteArrayDeserializer.class.getName());
        properties.put("value.deserializer", ByteArrayDeserializer.class.getName());
        properties.put("isolation.level", "read_committed");
        properties.put("enable.auto.commit", false);
        final List<Long> records = new ArrayList<>();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
            final List<TopicPartition> partitions =
                    Collections.singletonList(new TopicPartition(topic, 0));
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            while (records.size() < expected.size() && System.nanoTime() < deadline) {
                for (ConsumerRecord<byte[], byte[]> record :
                        consumer.poll(Duration.ofMillis(100))) {
                    records.add(decodeRecord(record));
                }
            }
        }
        if (strictOrder) {
            assertThat(records)
                    .as("visible committed Kafka records")
                    .containsExactlyElementsOf(expected);
        } else {
            assertThat(records)
                    .as("visible committed Kafka records")
                    .containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    private static Properties kafkaProperties() {
        final Properties properties = new Properties();
        properties.put("bootstrap.servers", KAFKA.getBootstrapServers());
        return properties;
    }

    private static long decodeRecord(ConsumerRecord<byte[], byte[]> record) {
        return ByteBuffer.wrap(record.value()).getLong();
    }

    private static final class RecordSerializer implements SerializationSchema<Long> {
        private final SharedReference<PipelineControls> controls;

        private RecordSerializer(SharedReference<PipelineControls> controls) {
            this.controls = controls;
        }

        @Override
        public byte[] serialize(Long value) {
            controls.get().writtenRecords.add(value);
            return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
        }
    }

    /**
     * Coordinates the test thread, source task, and asynchronous snapshot threads through source
     * permits, checkpoint notifications, and snapshot gates.
     */
    private static final class PipelineControls {
        private final boolean blockAfterFirstCheckpoint;
        private final AtomicLong firstCheckpoint = new AtomicLong(-1L);
        private final BlockingQueue<Long> emittedRecords = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long> processedRecords = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long> writtenRecords = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long> blockedCheckpoints = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long> snapshottedCheckpoints = new LinkedBlockingQueue<>();
        private final CountDownLatch releaseCheckpointGates = new CountDownLatch(1);
        private int permits;
        @Nullable private CompletableFuture<Void> pendingPermit;

        private PipelineControls(boolean blockAfterFirstCheckpoint) {
            this.blockAfterFirstCheckpoint = blockAfterFirstCheckpoint;
        }

        private static PipelineControls blockingSnapshotsAfterFirstCheckpoint() {
            return new PipelineControls(true);
        }

        private static PipelineControls withoutSnapshotBlocking() {
            return new PipelineControls(false);
        }

        private synchronized CompletionStage<Void> acquire() {
            if (permits > 0) {
                permits--;
                return CompletableFuture.completedFuture(null);
            }
            checkState(pendingPermit == null, "Expected single-subtask source");
            pendingPermit = new CompletableFuture<>();
            return pendingPermit;
        }

        private void allowRecord() {
            final CompletableFuture<Void> permit;
            synchronized (this) {
                if (pendingPermit == null) {
                    permits++;
                    return;
                }
                permit = pendingPermit;
                pendingPermit = null;
            }
            permit.complete(null);
        }
    }

    private static final class PermitRateLimiter implements RateLimiter<NumberSequenceSplit> {
        private final SharedReference<PipelineControls> controls;

        private PermitRateLimiter(SharedReference<PipelineControls> controls) {
            this.controls = controls;
        }

        @Override
        public CompletionStage<Void> acquire(int numberOfEvents) {
            return controls.get().acquire();
        }
    }

    private static final class CheckpointGate
            implements MapFunction<Long, Long>, CheckpointedFunction {
        private final SharedReference<PipelineControls> controls;
        private transient ListState<Long> state;

        private CheckpointGate(SharedReference<PipelineControls> controls) {
            this.controls = controls;
        }

        @Override
        public Long map(Long value) {
            controls.get().processedRecords.add(value);
            return value;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            controls.get().firstCheckpoint.compareAndSet(-1L, context.getCheckpointId());
            // Persist a value so GateSerializer can block the asynchronous snapshot.
            state.update(Collections.singletonList(context.getCheckpointId()));
            controls.get().snapshottedCheckpoints.add(context.getCheckpointId());
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            state =
                    context.getOperatorStateStore()
                            .getListState(
                                    new ListStateDescriptor<>(
                                            "checkpoint-id", new GateSerializer(controls)));
        }
    }

    private static final class GateSerializer extends TypeSerializerSingleton<Long> {
        @Nullable private final SharedReference<PipelineControls> controls;

        private GateSerializer(@Nullable SharedReference<PipelineControls> controls) {
            this.controls = controls;
        }

        @Override
        public boolean isImmutableType() {
            return true;
        }

        @Override
        public Long createInstance() {
            return 0L;
        }

        @Override
        public Long copy(Long value) {
            return value;
        }

        @Override
        public Long copy(Long value, Long reuse) {
            return value;
        }

        @Override
        public int getLength() {
            return Long.BYTES;
        }

        @Override
        public void serialize(Long checkpointId, DataOutputView output) throws IOException {
            if (controls != null
                    && controls.get().blockAfterFirstCheckpoint
                    && checkpointId != controls.get().firstCheckpoint.get()) {
                controls.get().blockedCheckpoints.add(checkpointId);
                try {
                    // Block until cancellation interrupts this thread or teardown releases
                    // the gate. Record and checkpoint waits are bounded by the test.
                    controls.get().releaseCheckpointGates.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Checkpoint cancelled by test", e);
                }
            }
            output.writeLong(checkpointId);
        }

        @Override
        public Long deserialize(DataInputView input) throws IOException {
            return input.readLong();
        }

        @Override
        public Long deserialize(Long reuse, DataInputView input) throws IOException {
            return deserialize(input);
        }

        @Override
        public void copy(DataInputView input, DataOutputView output) throws IOException {
            output.writeLong(input.readLong());
        }

        @Override
        public TypeSerializerSnapshot<Long> snapshotConfiguration() {
            return new GateSerializerSnapshot();
        }
    }

    /** The gate is test coordination only; the checkpoint's persisted value is a plain long. */
    public static final class GateSerializerSnapshot extends SimpleTypeSerializerSnapshot<Long> {
        public GateSerializerSnapshot() {
            super(() -> new GateSerializer(null));
        }
    }
}
