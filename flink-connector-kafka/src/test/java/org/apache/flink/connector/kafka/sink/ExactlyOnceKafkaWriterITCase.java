/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.kafka.sink;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.internal.CheckpointTransaction;
import org.apache.flink.connector.kafka.sink.internal.FlinkKafkaInternalProducer;
import org.apache.flink.connector.kafka.sink.internal.ProducerPoolImpl;
import org.apache.flink.connector.kafka.sink.internal.TransactionFinished;
import org.apache.flink.connector.kafka.sink.internal.TransactionOwnership;
import org.apache.flink.connector.kafka.sink.internal.WritableBackchannel;
import org.apache.flink.connector.kafka.util.AdminUtils;
import org.apache.flink.core.testutils.CommonTestUtils;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.test.junit5.MiniClusterExtension;

import com.google.common.collect.Iterables;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TransactionListing;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.apache.flink.connector.kafka.sink.internal.TransactionalIdFactory.buildTransactionalId;
import static org.apache.flink.connector.kafka.testutils.KafkaUtil.createNewTopicAndWaitForPartitionAssignment;
import static org.apache.flink.connector.kafka.testutils.KafkaUtil.drainAllRecordsFromTopic;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatCode;

/** Tests for the standalone KafkaWriter. */
public class ExactlyOnceKafkaWriterITCase extends KafkaWriterTestBase {

    @RegisterExtension
    public static final MiniClusterExtension MINI_CLUSTER_RESOURCE =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(2)
                            .setNumberSlotsPerTaskManager(8)
                            .setConfiguration(new Configuration())
                            .build());

    private static final Consumer<KafkaSinkBuilder<?>> EXACTLY_ONCE =
            sink -> sink.setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE);

    /**
     * The exceptions that tell a producer on its next send that it has been fenced. Which one it
     * gets depends on the transaction protocol of the broker. With the legacy protocol the producer
     * registers the partition at the transaction coordinator before it sends, and the coordinator
     * answers with {@link ProducerFencedException}. With {@code transaction.version} 2 (KIP-890)
     * the producer sends right away and the partition leader rejects the records with {@link
     * InvalidProducerEpochException}.
     */
    private static final Class<?>[] FENCED_EXCEPTIONS = {
        ProducerFencedException.class, InvalidProducerEpochException.class
    };

    @Test
    void testFlushAsyncErrorPropagationAndErrorCounter() throws Exception {
        Properties properties = getKafkaClientConfiguration();

        final SinkWriterMetricGroup metricGroup = createSinkWriterMetricGroup();

        final KafkaWriter<Integer> writer =
                createWriter(
                        DeliveryGuarantee.EXACTLY_ONCE,
                        new SinkInitContext(metricGroup, timeService, null));
        final Counter numRecordsOutErrors = metricGroup.getNumRecordsOutErrorsCounter();
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(0L);

        triggerProducerException(writer, properties);

        // test flush
        assertThatCode(() -> writer.flush(false)).rootCause().isInstanceOfAny(FENCED_EXCEPTIONS);
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(1L);

        assertThatCode(() -> writer.write(1, SINK_WRITER_CONTEXT))
                .as("the exception is not thrown again")
                .doesNotThrowAnyException();
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(1L);

        // async exception is checked and thrown on close
        assertThatCode(writer::close).rootCause().isInstanceOfAny(FENCED_EXCEPTIONS);
    }

    @Test
    void testWriteAsyncErrorPropagationAndErrorCounter() throws Exception {
        Properties properties = getKafkaClientConfiguration();

        final SinkWriterMetricGroup metricGroup = createSinkWriterMetricGroup();

        final KafkaWriter<Integer> writer =
                createWriter(
                        DeliveryGuarantee.EXACTLY_ONCE,
                        new SinkInitContext(metricGroup, timeService, null));
        final Counter numRecordsOutErrors = metricGroup.getNumRecordsOutErrorsCounter();
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(0L);

        triggerProducerException(writer, properties);
        // to ensure that the exceptional send request has completed
        writer.getCurrentProducer().flush();

        assertThatCode(() -> writer.write(1, SINK_WRITER_CONTEXT))
                .rootCause()
                .isInstanceOfAny(FENCED_EXCEPTIONS);
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(1L);

        assertThatCode(() -> writer.write(1, SINK_WRITER_CONTEXT))
                .as("the exception is not thrown again")
                .doesNotThrowAnyException();
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(1L);

        // async exception is checked and thrown on close
        assertThatCode(writer::close).rootCause().isInstanceOfAny(FENCED_EXCEPTIONS);
    }

    @Test
    void testMailboxAsyncErrorPropagationAndErrorCounter() throws Exception {
        Properties properties = getKafkaClientConfiguration();

        SinkInitContext sinkInitContext =
                new SinkInitContext(createSinkWriterMetricGroup(), timeService, null);

        final KafkaWriter<Integer> writer =
                createWriter(DeliveryGuarantee.EXACTLY_ONCE, sinkInitContext);
        final Counter numRecordsOutErrors =
                sinkInitContext.metricGroup.getNumRecordsOutErrorsCounter();
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(0L);

        triggerProducerException(writer, properties);
        // to ensure that the exceptional send request has completed
        writer.getCurrentProducer().flush();

        assertThatCode(
                        () -> {
                            while (sinkInitContext.getMailboxExecutor().tryYield()) {
                                // execute all mails
                            }
                        })
                .rootCause()
                .isInstanceOfAny(FENCED_EXCEPTIONS);

        assertThat(numRecordsOutErrors.getCount()).isEqualTo(1L);

        assertThatCode(() -> writer.write(1, SINK_WRITER_CONTEXT))
                .as("the exception is not thrown again")
                .doesNotThrowAnyException();
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(1L);

        // async exception is checked and thrown on close
        assertThatCode(writer::close).rootCause().isInstanceOfAny(FENCED_EXCEPTIONS);
    }

    @Test
    void testCloseAsyncErrorPropagationAndErrorCounter() throws Exception {
        Properties properties = getKafkaClientConfiguration();

        final SinkWriterMetricGroup metricGroup = createSinkWriterMetricGroup();

        final KafkaWriter<Integer> writer =
                createWriter(
                        DeliveryGuarantee.EXACTLY_ONCE,
                        new SinkInitContext(metricGroup, timeService, null));
        final Counter numRecordsOutErrors = metricGroup.getNumRecordsOutErrorsCounter();
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(0L);

        triggerProducerException(writer, properties);
        // to ensure that the exceptional send request has completed
        writer.getCurrentProducer().flush();

        // test flush
        assertThatCode(writer::close)
                .as("flush should throw the exception from the WriterCallback")
                .rootCause()
                .isInstanceOfAny(FENCED_EXCEPTIONS);
        assertThat(numRecordsOutErrors.getCount()).isEqualTo(1L);
    }

    private void triggerProducerException(KafkaWriter<Integer> writer, Properties properties)
            throws IOException {
        final String transactionalId = writer.getCurrentProducer().getTransactionalId();

        try (FlinkKafkaInternalProducer<byte[], byte[]> producer =
                new FlinkKafkaInternalProducer<>(properties, transactionalId)) {
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(topic, "1".getBytes()));
            producer.commitTransaction();
        }

        writer.write(1, SINK_WRITER_CONTEXT);
    }

    /** Test that producer is not accidentally recreated or pool is used. */
    @Test
    void shouldAbortLingeringTransactions() throws Exception {
        try (final ExactlyOnceKafkaWriter<Integer> failedWriter =
                createWriter(DeliveryGuarantee.EXACTLY_ONCE)) {

            // create two lingering transactions
            onCheckpointBarrier(failedWriter, 1);
            onCheckpointBarrier(failedWriter, 2);

            // use state to ensure that the new writer knows about the old prefix
            KafkaWriterState state =
                    new KafkaWriterState(
                            failedWriter.getTransactionalIdPrefix(),
                            0,
                            1,
                            TransactionOwnership.IMPLICIT_BY_SUBTASK_ID,
                            List.of());

            try (final KafkaWriter<Integer> recoveredWriter =
                    restoreWriter(EXACTLY_ONCE, List.of(state), createInitContext())) {
                recoveredWriter.write(1, SINK_WRITER_CONTEXT);

                recoveredWriter.flush(false);
                Collection<KafkaCommittable> committables = recoveredWriter.prepareCommit();
                recoveredWriter.snapshotState(1);
                assertThat(committables).hasSize(1);
                final KafkaCommittable committable = committables.stream().findFirst().get();
                assertThat(committable.getProducer().isPresent()).isTrue();

                committable.getProducer().get().commitTransaction();

                List<ConsumerRecord<byte[], byte[]>> records =
                        drainAllRecordsFromTopic(topic, getKafkaClientConfiguration(), true);
                assertThat(records).hasSize(1);
            }
        }
    }

    /** Test that writer does not abort those transactions that are passed in as writer state. */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    void shouldNotAbortPrecommittedTransactions(int numCheckpointed) throws Exception {
        try (final KafkaWriter<Integer> failedWriter =
                createWriter(DeliveryGuarantee.EXACTLY_ONCE)) {

            // create three precommitted transactions
            List<KafkaWriterState> states =
                    Arrays.asList(
                            onCheckpointBarrier(failedWriter, 1).f0, // 1 transaction
                            onCheckpointBarrier(failedWriter, 2).f0, // 2 transactions
                            onCheckpointBarrier(failedWriter, 3).f0); // 3 transactions

            // assume a varying number of states that have been checkpointed
            try (final ExactlyOnceKafkaWriter<Integer> recoveredWriter =
                    restoreWriter(
                            this::withPooling,
                            List.of(states.get(numCheckpointed - 1)),
                            createInitContext())) {
                // test abort of recoveredWriter; this should abort all transactions that have
                // not been in the part of the checkpoint
                try (AdminClient admin = AdminClient.create(getKafkaClientConfiguration())) {
                    assertThat(
                                    AdminUtils.getOpenTransactionsForTopics(
                                            admin, Collections.singleton(topic)))
                            .hasSize(numCheckpointed);
                }
            }
        }
    }

    /**
     * Test that writer does not abort the transactions of other producers, even if their
     * transactional ids start with the prefix of the writer.
     */
    @ParameterizedTest
    @CsvSource({
        // sinks with a prefix that extends the prefix of the writer
        "0-0-0, true",
        "0-0-0, false",
        "-2-0-0, true",
        "-2-0-0, false",
        // producers that are not a sink
        "-a-b, true",
        "-a-b, false"
    })
    void shouldNotAbortTransactionsOfOtherProducers(String otherIdSuffix, boolean sameTopic)
            throws Exception {
        final Properties properties = getKafkaClientConfiguration();
        final String prefix = "sink-" + topic;
        final String otherTopic = sameTopic ? topic : topic + "-other";
        final byte[] value = {1};
        if (!sameTopic) {
            // without a producer on the topic of the writer, the open transactions of all topics
            // are listed
            createNewTopicAndWaitForPartitionAssignment(otherTopic, 1, (short) 1, properties);
        }

        try (FlinkKafkaInternalProducer<byte[], byte[]> otherProducer =
                new FlinkKafkaInternalProducer<>(properties, prefix + otherIdSuffix)) {
            otherProducer.initTransactions();
            otherProducer.beginTransaction();
            otherProducer.send(new ProducerRecord<>(otherTopic, value));
            otherProducer.flush();
            // the writer has to see the transaction, otherwise the test does not cover its filter
            try (Admin admin = AdminClient.create(properties)) {
                assertThat(AdminUtils.getOpenTransactionsForTopics(admin, List.of(topic)))
                        .extracting(TransactionListing::transactionalId)
                        .contains(prefix + otherIdSuffix);
            }

            try (final ExactlyOnceKafkaWriter<Integer> writer =
                    createWriter(
                            builder -> withPooling(builder).setTransactionalIdPrefix(prefix),
                            createInitContext())) {
                assertThatCode(otherProducer::commitTransaction).doesNotThrowAnyException();
            }
        }

        // the broker confirms the commit before it writes the commit markers
        CommonTestUtils.waitUtil(
                () -> {
                    final List<ConsumerRecord<byte[], byte[]>> records =
                            drainAllRecordsFromTopic(otherTopic, properties, true);
                    if (records.isEmpty()) {
                        return false;
                    }
                    assertThat(records)
                            .singleElement()
                            .extracting(ConsumerRecord::value)
                            .isEqualTo(value);
                    return true;
                },
                Duration.ofSeconds(30),
                Duration.ofMillis(100),
                "The committed record of the other producer is not visible on " + otherTopic);
    }

    /**
     * With {@code POOLING}, a committed transactional id is reused for a later checkpoint under a
     * newer epoch. A recovery from the earlier checkpoint still lists the id as precommitted, and
     * the committer's commit will be fenced. The broker-side transaction reported under the newer
     * epoch must be aborted on recovery, but the id itself must stay reserved: the committer's
     * fenced re-commit of the restored transaction is reported on the backchannel after recovery,
     * and it must not tear down whatever producer the id has been reused for by then (FLINK-40626).
     */
    @Test
    void shouldAbortSupersededPrecommittedTransactionOnRecovery() throws Exception {
        String prefix = getTransactionalPrefix();
        Consumer<KafkaSinkBuilder<?>> withPoolingAndPrefix =
                builder -> withPooling(builder).setTransactionalIdPrefix(prefix);
        final KafkaWriterState stateOfCheckpoint1;
        final CheckpointTransaction precommitted;
        try (final ExactlyOnceKafkaWriter<Integer> failedWriter =
                createWriter(withPoolingAndPrefix, createInitContext())) {
            Tuple2<KafkaWriterState, KafkaCommittable> checkpoint1 =
                    onCheckpointBarrier(failedWriter, 1);
            stateOfCheckpoint1 = checkpoint1.f0;
            precommitted =
                    Iterables.getOnlyElement(stateOfCheckpoint1.getPrecommittedTransactionalIds());
            assertThat(precommitted.hasKnownProducerIdAndEpoch()).isTrue();
            assertThat(precommitted.getEpoch()).isEqualTo(checkpoint1.f1.getEpoch());

            // the committer commits checkpoint 1 and hands the id back to the pool
            checkpoint1.f1.getProducer().get().commitTransaction();
            try (WritableBackchannel<TransactionFinished> backchannel =
                    getBackchannel(failedWriter)) {
                backchannel.send(TransactionFinished.successful(precommitted.getTransactionalId()));
            }
            onCheckpointBarrier(failedWriter, 2);
            // checkpoint 3 reuses the id of checkpoint 1 under a bumped epoch
            KafkaCommittable checkpoint3 = onCheckpointBarrier(failedWriter, 3).f1;
            assertThat(checkpoint3.getTransactionalId())
                    .isEqualTo(precommitted.getTransactionalId());
            assertThat(checkpoint3.getEpoch()).isGreaterThan(precommitted.getEpoch());
            // the job fails here; the transactions of checkpoints 2 and 3 linger on the broker
        }

        try (AdminClient admin = AdminClient.create(getKafkaClientConfiguration())) {
            assertThat(AdminUtils.getOpenTransactionsForTopics(admin, Collections.singleton(topic)))
                    .hasSize(2);

            // recovery from checkpoint 1 with the same prefix, as on an actual job restart
            try (final ExactlyOnceKafkaWriter<Integer> recoveredWriter =
                    restoreWriter(
                            withPoolingAndPrefix,
                            List.of(stateOfCheckpoint1),
                            createInitContext())) {
                assertThat(recoveredWriter.getTransactionalIdPrefix())
                        .isEqualTo(stateOfCheckpoint1.getTransactionalIdPrefix());
                assertThat(
                                AdminUtils.getOpenTransactionsForTopics(
                                        admin, Collections.singleton(topic)))
                        .isEmpty();

                // the id stays reserved: still ongoing, and not reused for the first new
                // transaction
                assertThat(recoveredWriter.getProducerPool().getOngoingTransactions())
                        .extracting(CheckpointTransaction::getTransactionalId)
                        .contains(precommitted.getTransactionalId());
                assertThat(recoveredWriter.getCurrentProducer().getTransactionalId())
                        .isNotEqualTo(precommitted.getTransactionalId());

                // the committer eventually reports its fenced re-commit of the restored
                // transaction; that must release the id without touching the new transaction
                try (WritableBackchannel<TransactionFinished> backchannel =
                        getBackchannel(recoveredWriter)) {
                    backchannel.send(
                            TransactionFinished.erroneously(precommitted.getTransactionalId()));
                    recoveredWriter.write(1, SINK_WRITER_CONTEXT);
                    recoveredWriter.flush(false);
                    Collection<KafkaCommittable> committables = recoveredWriter.prepareCommit();
                    recoveredWriter.snapshotState(1000);
                    KafkaCommittable committable = Iterables.getOnlyElement(committables);
                    assertThat(committable.getProducer()).isPresent();
                    assertThatCode(() -> committable.getProducer().get().commitTransaction())
                            .doesNotThrowAnyException();
                }
                // the restored entry is gone; the id is free again and the next transaction
                // took it under the live producer's epoch
                assertThat(recoveredWriter.getCurrentProducer().getTransactionalId())
                        .isEqualTo(precommitted.getTransactionalId());
                assertThat(recoveredWriter.getProducerPool().getOngoingTransactions())
                        .doesNotContain(precommitted)
                        .filteredOn(
                                t ->
                                        t.getTransactionalId()
                                                .equals(precommitted.getTransactionalId()))
                        .hasSize(1)
                        .allSatisfy(
                                t ->
                                        assertThat(t.getEpoch())
                                                .isGreaterThan(precommitted.getEpoch()));
            }
        }
    }

    /** Test that producers are reused when committed. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void usePooledProducerForTransactional(boolean successfulTransaction) throws Exception {
        try (final ExactlyOnceKafkaWriter<Integer> writer =
                createWriter(DeliveryGuarantee.EXACTLY_ONCE)) {
            assertThat(getProducers(writer)).hasSize(0);

            writer.write(1, SINK_WRITER_CONTEXT);
            writer.flush(false);
            Collection<KafkaCommittable> committables0 = writer.prepareCommit();
            writer.snapshotState(1);
            assertThat(committables0).hasSize(1);
            final KafkaCommittable committable = committables0.stream().findFirst().get();
            assertThat(committable.getProducer().isPresent()).isTrue();

            FlinkKafkaInternalProducer<?, ?> firstProducer = committable.getProducer().get();
            assertThat(firstProducer != writer.getCurrentProducer())
                    .as("Expected different producer")
                    .isTrue();

            // recycle first producer, KafkaCommitter would commit it and then return it
            assertThat(getProducers(writer)).hasSize(0);
            firstProducer.commitTransaction();
            try (WritableBackchannel<TransactionFinished> backchannel = getBackchannel(writer)) {
                backchannel.send(
                        new TransactionFinished(
                                firstProducer.getTransactionalId(), successfulTransaction));
            }

            writer.write(1, SINK_WRITER_CONTEXT);
            writer.flush(false);
            Collection<KafkaCommittable> committables1 = writer.prepareCommit();
            writer.snapshotState(2);
            assertThat(committables1).hasSize(1);
            final KafkaCommittable committable1 = committables1.stream().findFirst().get();
            assertThat(committable1.getProducer().isPresent()).isTrue();

            assertThat(firstProducer == writer.getCurrentProducer())
                    .as("Expected recycled producer")
                    .isEqualTo(successfulTransaction);
        }
    }

    /**
     * Tests that if a pre-commit attempt occurs on an empty transaction, the writer should not emit
     * a KafkaCommittable, and instead immediately commit the empty transaction and recycle the
     * producer.
     */
    @Test
    void prepareCommitForEmptyTransaction() throws Exception {
        try (final ExactlyOnceKafkaWriter<Integer> writer =
                createWriter(DeliveryGuarantee.EXACTLY_ONCE)) {
            assertThat(getProducers(writer)).hasSize(0);

            // no data written to current transaction
            writer.flush(false);
            Collection<KafkaCommittable> emptyCommittables = writer.prepareCommit();

            assertThat(emptyCommittables).hasSize(0);
            assertThat(getProducers(writer)).hasSize(1);
            final FlinkKafkaInternalProducer<?, ?> recycledProducer =
                    Iterables.getFirst(getProducers(writer), null);
            assertThat(recycledProducer.isInTransaction()).isFalse();
        }
    }

    /**
     * Tests that open transactions are automatically aborted on close such that successive writes
     * succeed.
     */
    @Test
    void testAbortOnClose() throws Exception {
        Properties properties = getKafkaClientConfiguration();
        try (final KafkaWriter<Integer> writer = createWriter(DeliveryGuarantee.EXACTLY_ONCE)) {
            writer.write(1, SINK_WRITER_CONTEXT);
            assertThat(drainAllRecordsFromTopic(topic, properties, true)).hasSize(0);
        }

        try (final KafkaWriter<Integer> writer = createWriter(DeliveryGuarantee.EXACTLY_ONCE)) {
            writer.write(2, SINK_WRITER_CONTEXT);
            writer.flush(false);
            Collection<KafkaCommittable> committables = writer.prepareCommit();
            writer.snapshotState(1L);

            // manually commit here, which would only succeed if the first transaction was aborted
            assertThat(committables).hasSize(1);
            final KafkaCommittable committable = committables.stream().findFirst().get();
            String transactionalId = committable.getTransactionalId();
            try (FlinkKafkaInternalProducer<byte[], byte[]> producer =
                    new FlinkKafkaInternalProducer<>(properties, transactionalId)) {
                producer.resumeTransaction(committable.getProducerId(), committable.getEpoch());
                producer.commitTransaction();
            }

            assertThat(drainAllRecordsFromTopic(topic, properties, true)).hasSize(1);
        }
    }

    @Test
    void testPoolingClosesAdminClient() throws Exception {
        final ExactlyOnceKafkaWriter<Integer> writer =
                createExactlyOnceWriter(TransactionNamingStrategy.POOLING);
        // The outer try provides fallback cleanup so a failing test does not leak the client.
        // The closure assertion runs before that fallback cleanup.
        try (final Admin adminClient = writer.getAdminClient()) {
            try (writer) {
                assertThat(adminClient)
                        .as("POOLING lists transactions through an admin client")
                        .isNotNull();
                assertThat(adminClient.listTopics().names().get(10, TimeUnit.SECONDS))
                        .contains(topic);
            }

            assertThatThrownBy(() -> adminClient.listTopics().names().get(10, TimeUnit.SECONDS))
                    .as("The writer must close its admin client")
                    .hasRootCauseExactlyInstanceOf(IllegalStateException.class)
                    .hasRootCauseMessage("Cannot accept new calls when AdminClient is closing.");
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = TransactionNamingStrategy.class,
            names = "POOLING",
            mode = EnumSource.Mode.EXCLUDE)
    void testNonPoolingStrategiesNeverCreateAdminClient(TransactionNamingStrategy namingStrategy)
            throws Exception {
        final ExactlyOnceKafkaWriter<Integer> writer = createExactlyOnceWriter(namingStrategy);
        try (writer) {
            assertThat(writer.getAdminClient())
                    .as("Naming strategy %s should not create an admin client", namingStrategy)
                    .isNull();
        }
        assertThat(writer.getAdminClient())
                .as("Closing the writer must not create an admin client")
                .isNull();
    }

    /** Test that producers are reused when committed. */
    @Test
    void shouldSkipIdsOfCommitterForPooledTransactions() throws Exception {
        String prefix = getTransactionalPrefix();
        CheckpointTransaction t1 = new CheckpointTransaction(buildTransactionalId(prefix, 0, 2), 2);
        CheckpointTransaction t2 = new CheckpointTransaction(buildTransactionalId(prefix, 0, 4), 4);
        final KafkaWriterState writerState =
                new KafkaWriterState(
                        prefix,
                        0,
                        1,
                        TransactionOwnership.EXPLICIT_BY_WRITER_STATE,
                        Arrays.asList(t1, t2));

        SinkInitContext initContext = createInitContext();
        int checkpointId = 9;
        initContext.setRestoredCheckpointId(checkpointId);
        try (final ExactlyOnceKafkaWriter<Integer> writer =
                        restoreWriter(
                                this::withPooling,
                                Collections.singletonList(writerState),
                                initContext);
                WritableBackchannel<TransactionFinished> backchannel = getBackchannel(writer)) {
            // offsets leave out the used 2 and 4
            for (int expectedOffset : new int[] {0, 1, 3, 5, 6}) {
                assertThat(writer.getCurrentProducer().getTransactionalId())
                        .isEqualTo(buildTransactionalId(prefix, 0, expectedOffset));
                writer.write(checkpointId, SINK_WRITER_CONTEXT);
                writer.flush(false);
                writer.prepareCommit();
                writer.snapshotState(++checkpointId);
            }

            // free 4, which also frees 2; 2 is returned first and then 4
            backchannel.send(new TransactionFinished(t2.getTransactionalId(), true));
            writer.write(checkpointId, SINK_WRITER_CONTEXT);
            writer.prepareCommit();
            writer.snapshotState(++checkpointId);
            assertThat(writer.getCurrentProducer().getTransactionalId())
                    .isEqualTo(t1.getTransactionalId());

            writer.write(checkpointId, SINK_WRITER_CONTEXT);
            writer.prepareCommit();
            writer.snapshotState(++checkpointId);
            assertThat(writer.getCurrentProducer().getTransactionalId())
                    .isEqualTo(t2.getTransactionalId());
        }
    }

    private ExactlyOnceKafkaWriter<Integer> createExactlyOnceWriter(
            TransactionNamingStrategy namingStrategy) throws IOException {
        return createWriter(
                builder ->
                        builder.setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                                .setTransactionNamingStrategy(namingStrategy),
                createInitContext());
    }

    private static Collection<FlinkKafkaInternalProducer<byte[], byte[]>> getProducers(
            ExactlyOnceKafkaWriter<Integer> writer) {
        return ((ProducerPoolImpl) writer.getProducerPool()).getProducers();
    }

    private KafkaSinkBuilder<?> withPooling(KafkaSinkBuilder<?> builder) {
        return builder.setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionNamingStrategy(TransactionNamingStrategy.POOLING);
    }

    private Tuple2<KafkaWriterState, KafkaCommittable> onCheckpointBarrier(
            KafkaWriter<Integer> failedWriter, int checkpointId)
            throws IOException, InterruptedException {
        // constant number to force the same partition
        failedWriter.write(1, SINK_WRITER_CONTEXT);
        failedWriter.flush(false);
        KafkaCommittable committable = Iterables.getOnlyElement(failedWriter.prepareCommit());
        KafkaWriterState state = Iterables.getOnlyElement(failedWriter.snapshotState(checkpointId));
        return Tuple2.of(state, committable);
    }
}
