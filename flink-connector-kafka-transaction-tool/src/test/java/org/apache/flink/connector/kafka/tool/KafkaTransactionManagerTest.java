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

import org.apache.flink.connector.kafka.sink.internal.FlinkKafkaInternalProducer;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.TransactionDescription;
import org.apache.kafka.clients.admin.TransactionState;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TransactionalIdAuthorizationException;
import org.apache.kafka.common.errors.TransactionalIdNotFoundException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/** Unit tests for {@link KafkaTransactionManager} input validation and error handling. */
class KafkaTransactionManagerTest {

    private final KafkaTransactionManager manager = new KafkaTransactionManager();

    @Test
    void testAbortWithNullBootstrapServers() {
        assertThatThrownBy(() -> manager.abortTransaction(null, "tx-1"))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Bootstrap servers cannot be null");
    }

    @Test
    void testAbortWithEmptyBootstrapServers() {
        assertThatThrownBy(() -> manager.abortTransaction("", "tx-1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Bootstrap servers cannot be empty");
    }

    @Test
    void testAbortWithMissingBootstrapPortReportsNoAttempt() {
        assertThatThrownBy(() -> manager.abortTransaction("missing-port", "tx-1"))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Cannot verify transactional ID 'tx-1'; abort was not attempted.")
                .hasCauseInstanceOf(KafkaException.class);
    }

    @Test
    void testAbortWithNullTransactionalId() {
        assertThatThrownBy(() -> manager.abortTransaction("localhost:9092", null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("Transactional ID cannot be null");
    }

    @Test
    void testAbortWithEmptyTransactionalId() {
        assertThatThrownBy(() -> manager.abortTransaction("localhost:9092", ""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Transactional ID cannot be empty");
    }

    @Test
    void testCommitWithNegativeProducerId() {
        assertThatThrownBy(() -> manager.commitTransaction("localhost:9092", "tx-1", -1, (short) 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Producer ID must be non-negative");
    }

    @Test
    void testCommitWithNegativeEpoch() {
        assertThatThrownBy(
                        () -> manager.commitTransaction("localhost:9092", "tx-1", 100, (short) -1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Epoch must be non-negative");
    }

    @Test
    void testCommitWithMissingBootstrapPortReportsNoAttempt() {
        assertThatThrownBy(() -> manager.commitTransaction("missing-port", "tx-1", 100, (short) 2))
                .hasMessage("Cannot verify transactional ID 'tx-1'; commit was not attempted.")
                .hasCauseInstanceOf(KafkaException.class);
    }

    @ParameterizedTest
    @CsvSource({
        "COMPLETE_COMMIT, 2, false",
        "PREPARE_COMMIT, 2, false",
        "COMPLETE_COMMIT, 3, true",
        "PREPARE_COMMIT, 3, true"
    })
    void testCommittedTransactionIsReportedWithoutSendingCommit(
            TransactionState state, int brokerEpoch, boolean useTransactionV2) {
        final KafkaTransactionManager manager =
                managerWithoutProducer(TransactionLookups.inState(state, 100, brokerEpoch));

        assertThatCode(
                        () ->
                                manager.commitTransaction(
                                        "localhost:9092", "tx-1", 100, (short) 2, useTransactionV2))
                .doesNotThrowAnyException();
    }

    @ParameterizedTest
    @CsvSource({
        "ONGOING, 101, 2, false",
        "ONGOING, 100, 3, false",
        "ONGOING, 100, 3, true",
        "COMPLETE_ABORT, 100, 2, false",
        "PREPARE_ABORT, 100, 2, false",
        "EMPTY, 100, 2, false",
        "COMPLETE_COMMIT, 100, 2, true",
        "PREPARE_COMMIT, 100, 2, true",
        "COMPLETE_COMMIT, 101, 2, false",
        "COMPLETE_COMMIT, 101, 0, true",
        "COMPLETE_COMMIT, 100, 4, true"
    })
    void testCommitIsRejectedBeforeCreatingProducer(
            TransactionState state,
            long brokerProducerId,
            int brokerEpoch,
            boolean useTransactionV2) {
        final KafkaTransactionManager manager =
                managerWithoutProducer(
                        TransactionLookups.inState(state, brokerProducerId, brokerEpoch));

        assertThatThrownBy(
                        () ->
                                manager.commitTransaction(
                                        "localhost:9092", "tx-1", 100, (short) 2, useTransactionV2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has state " + state)
                .hasMessageContaining(
                        "producer ID " + brokerProducerId + " and epoch " + brokerEpoch)
                .hasMessageContaining("commit was not attempted");
    }

    @Test
    void testV1CommitAfterV2CommitExplainsTheAdvancedEpoch() {
        final KafkaTransactionManager manager =
                managerWithoutProducer(
                        TransactionLookups.inState(TransactionState.COMPLETE_COMMIT, 100, 3));

        assertThatThrownBy(
                        () -> manager.commitTransaction("localhost:9092", "tx-1", 100, (short) 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("commit was not attempted")
                .hasMessageContaining("already committed using V2");
    }

    @Test
    void testV2RetryAtLastEpochSendsOriginalProducerIdToCoordinator() {
        final short lastEpoch = Short.MAX_VALUE - 1;
        try (TestingProducer producer = new TestingProducer(() -> null)) {
            final KafkaTransactionManager manager =
                    new KafkaTransactionManager(
                            new Properties(),
                            (properties, id) -> producer,
                            TransactionLookups.inState(TransactionState.COMPLETE_COMMIT, 101, 0));
            assertThatThrownBy(
                            () ->
                                    manager.commitTransaction(
                                            "localhost:9092", "tx-1", 100, lastEpoch, false))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("commit was not attempted");

            manager.commitTransaction("localhost:9092", "tx-1", 100, lastEpoch, true);

            assertThat(producer.commitAttempts).isOne();
            assertThat(producer.getProducerId()).isEqualTo(100);
            assertThat(producer.getEpoch()).isEqualTo(lastEpoch);
        }
    }

    @Test
    void testCommitOfUnknownTransactionalIdIsNotAttempted() {
        final KafkaTransactionManager manager =
                managerWithoutProducer(
                        (adminProperties, id, producerId, timeoutMs) -> {
                            throw new ExecutionException(
                                    new TransactionalIdNotFoundException("Unknown ID"));
                        });

        assertThatThrownBy(
                        () -> manager.commitTransaction("localhost:9092", "tx-1", 100, (short) 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unknown transactional ID 'tx-1'; commit was not attempted.");
    }

    @Test
    void testAbortOfUnknownTransactionalIdIsNotAttempted() {
        final KafkaTransactionManager manager =
                managerWithoutProducer(
                        (adminProperties, id, producerId, timeoutMs) -> {
                            throw new ExecutionException(
                                    new TransactionalIdNotFoundException("Unknown ID"));
                        });

        assertThatThrownBy(() -> manager.abortTransaction("localhost:9092", "tx-1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unknown transactional ID 'tx-1'; abort was not attempted.");
    }

    @Test
    void testCommitIsNotAttemptedWhenTransactionStateCannotBeRead() {
        final TimeoutException timeout = new TimeoutException("Coordinator is not available");
        final KafkaTransactionManager manager =
                managerWithoutProducer(
                        (adminProperties, id, producerId, timeoutMs) -> {
                            throw new ExecutionException(timeout);
                        });

        assertThatThrownBy(
                        () -> manager.commitTransaction("localhost:9092", "tx-1", 100, (short) 2))
                .hasMessage("Cannot verify transactional ID 'tx-1'; commit was not attempted.")
                .hasCause(timeout);
    }

    @Test
    void testCommitIsSentWhenBrokerCannotDescribeTransactions() {
        final TestingProducer producer = new TestingProducer(() -> null);
        final KafkaTransactionManager manager =
                new KafkaTransactionManager(
                        new Properties(),
                        (properties, id) -> producer,
                        (adminProperties, id, producerId, timeoutMs) -> {
                            throw new ExecutionException(
                                    new UnsupportedVersionException("DescribeTransactions"));
                        });

        manager.commitTransaction("localhost:9092", "tx-1", 100, (short) 2);

        assertThat(producer.commitAttempts).isOne();
        assertThat(producer.isClosed()).isTrue();
    }

    @Test
    void testPaddedCommitIsNotAttemptedWhenBrokerCannotDescribeTransactions() {
        final KafkaTransactionManager manager =
                managerWithoutProducer(
                        (adminProperties, id, producerId, timeoutMs) -> {
                            throw new ExecutionException(
                                    new UnsupportedVersionException("DescribeTransactions"));
                        });

        assertThatThrownBy(
                        () -> manager.commitTransaction("localhost:9092", " tx-1 ", 100, (short) 2))
                .hasMessageContaining("cannot resolve the padded transactional ID")
                .hasMessageContaining("commit was not attempted")
                .hasCauseInstanceOf(UnsupportedVersionException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {" tx-1 ", "tx-1"})
    void testPaddedIdWithAnInaccessibleSpelling(String visibleId) throws Exception {
        final List<String> ids = List.of(" tx-1 ", "tx-1");
        final TransactionDescription visible =
                TransactionLookups.description(TransactionState.COMPLETE_COMMIT, 100, 0);
        final TransactionalIdAuthorizationException denied =
                new TransactionalIdAuthorizationException("Describe is not permitted");
        final Function<String, Future<TransactionDescription>> descriptions =
                id ->
                        id.equals(visibleId)
                                ? CompletableFuture.completedFuture(visible)
                                : CompletableFuture.failedFuture(denied);

        assertThat(KafkaTransactionManager.resolvePaddedId(descriptions, ids, 100, 1000))
                .isEqualTo(Map.entry(visibleId, visible));
        // The visible ID alone cannot establish which spelling held a different PID before
        // rollover.
        assertThatThrownBy(
                        () -> KafkaTransactionManager.resolvePaddedId(descriptions, ids, 101, 1000))
                .isInstanceOf(ExecutionException.class)
                .hasCause(denied);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPaddedIdUsesCompletedMatchWhenFirstLookupTimesOutOrFails(boolean timesOut)
            throws Exception {
        final String literalId = " tx-1 ";
        final String trimmedId = literalId.trim();
        final List<String> ids = List.of(literalId, trimmedId);
        final Future<TransactionDescription> unresolved =
                timesOut
                        ? new CompletableFuture<>()
                        : CompletableFuture.failedFuture(
                                new KafkaException("Coordinator unavailable"));
        final TransactionDescription alternate =
                TransactionLookups.description(TransactionState.ONGOING, 100, 2);
        final Function<String, Future<TransactionDescription>> descriptions =
                id ->
                        literalId.equals(id)
                                ? unresolved
                                : CompletableFuture.completedFuture(alternate);

        assertThat(KafkaTransactionManager.resolvePaddedId(descriptions, ids, 100, 0))
                .isEqualTo(Map.entry(trimmedId, alternate));
        assertThatThrownBy(() -> KafkaTransactionManager.resolvePaddedId(descriptions, ids, 101, 0))
                .isInstanceOf(
                        timesOut
                                ? java.util.concurrent.TimeoutException.class
                                : ExecutionException.class);
    }

    @Test
    void testResumeInterruptionReportsNoAttemptAndClosesProducer() {
        final TestingProducer producer =
                new TestingProducer(() -> null) {
                    @Override
                    public void resumeTransaction(long producerId, short epoch, boolean useV2) {
                        throw new InterruptException("Interrupted during resumption");
                    }
                };
        final KafkaTransactionManager manager =
                new KafkaTransactionManager(
                        new Properties(),
                        (properties, id) -> producer,
                        TransactionLookups.ongoing(100, 2));
        try {
            assertThatThrownBy(
                            () ->
                                    manager.commitTransaction(
                                            "localhost:9092", "tx-1", 100, (short) 2))
                    .hasMessageContaining("This invocation did not attempt to commit")
                    .hasCauseInstanceOf(InterruptException.class);
            assertThat(producer.commitAttempts).isZero();
            assertThat(producer.isClosed()).isTrue();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testClientPropertiesArePreservedAndToolPropertiesTakePrecedence() {
        final Properties clientProperties = new Properties();
        clientProperties.setProperty(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        clientProperties.setProperty(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
        clientProperties.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "180000");
        clientProperties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "configured:9092");
        clientProperties.setProperty(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "configured-tx");
        clientProperties.setProperty(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        clientProperties.setProperty(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        final Properties originalProperties = new Properties();
        originalProperties.putAll(clientProperties);
        final KafkaTransactionManager configuredManager =
                new KafkaTransactionManager(clientProperties);

        final Properties producerProperties =
                configuredManager.createProducerProperties("requested:9092", "requested-tx");

        assertThat(producerProperties)
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512")
                .containsEntry(ProducerConfig.MAX_BLOCK_MS_CONFIG, "180000")
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "requested:9092")
                .containsEntry(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "requested-tx")
                .containsEntry(
                        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                        ByteArraySerializer.class.getName())
                .containsEntry(
                        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                        ByteArraySerializer.class.getName());
        assertThat(clientProperties).isEqualTo(originalProperties);

        clientProperties.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "1");
        producerProperties.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "2");
        assertThat(configuredManager.createProducerProperties("other:9092", "other-tx"))
                .containsEntry(ProducerConfig.MAX_BLOCK_MS_CONFIG, "180000");
    }

    @Test
    void testAdminPropertiesPreserveClientConfigurationWithoutInjectingProducerSettings() {
        final Properties clientProperties = new Properties();
        clientProperties.setProperty(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        clientProperties.setProperty(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
        clientProperties.setProperty("custom.callback.option", "custom-value");
        clientProperties.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "180000");
        clientProperties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "configured:9092");
        clientProperties.setProperty(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "configured-tx");
        final Properties originalProperties = new Properties();
        originalProperties.putAll(clientProperties);
        final KafkaTransactionManager configuredManager =
                new KafkaTransactionManager(clientProperties);

        // Creating producer properties must not leak producer settings into Admin configuration.
        configuredManager.createProducerProperties("requested:9092", "requested-tx");
        final Properties adminProperties =
                configuredManager.createAdminProperties("requested:9092");

        assertThat(adminProperties)
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512")
                .containsEntry("custom.callback.option", "custom-value")
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "requested:9092")
                .doesNotContainKeys(
                        ProducerConfig.MAX_BLOCK_MS_CONFIG,
                        ProducerConfig.TRANSACTIONAL_ID_CONFIG,
                        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG);
        assertThat(clientProperties).isEqualTo(originalProperties);

        adminProperties.setProperty("custom.callback.option", "changed-value");
        assertThat(configuredManager.createAdminProperties("other:9092"))
                .containsEntry("custom.callback.option", "custom-value");
    }

    @Test
    void testDefaultClientPropertiesKeepKafkaTimeout() {
        final Properties producerProperties =
                manager.createProducerProperties("localhost:9092", "tx-1");

        assertThat(producerProperties).doesNotContainKey(ProducerConfig.MAX_BLOCK_MS_CONFIG);
    }

    @Test
    void testCommitTimeoutReportsUnknownOutcome() {
        final TimeoutException timeout = new TimeoutException("Commit acknowledgement timed out");

        assertUnknownCommitOutcome(() -> timeout, false);
    }

    @Test
    void testCommitInterruptionReportsUnknownOutcomeAndRestoresInterrupt() {
        assertUnknownCommitOutcome(() -> new InterruptException("Commit interrupted"), true);
    }

    @Test
    void testInterruptedCloseAfterCommitPreservesSuccessAndInterrupt() {
        final TestingProducer producer = new TestingProducer(() -> null);
        final KafkaTransactionManager manager =
                new KafkaTransactionManager(
                        new Properties(),
                        (properties, id) -> producer,
                        TransactionLookups.ongoing(100, 2));
        try {
            producer.closeFailure = () -> new InterruptException("Interrupted while closing");
            manager.commitTransaction("localhost:9092", "tx-1", 100, (short) 2);
            assertThat(producer.commitAttempts).isOne();
            assertThat(producer.isClosed()).isTrue();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void testFencedCommitRemainsAFailureWhenCloseAlsoFails() {
        final ProducerFencedException fenced = new ProducerFencedException("Producer fenced");
        final TestingProducer producer = new TestingProducer(() -> fenced);
        final KafkaException closeFailure = new KafkaException("Failed to close producer");
        producer.closeFailure = () -> closeFailure;
        final KafkaTransactionManager failingManager =
                new KafkaTransactionManager(
                        new Properties(),
                        (properties, id) -> producer,
                        TransactionLookups.ongoing(100, 2));

        assertThatThrownBy(
                        () ->
                                failingManager.commitTransaction(
                                        "localhost:9092", "tx-1", 100, (short) 2))
                .hasMessageContaining("Failed to commit transaction")
                .hasMessageContaining("already committed using V2")
                .hasCause(fenced);
        assertThat(fenced.getSuppressed()).containsExactly(closeFailure);
        assertThat(producer.isClosed()).isTrue();
    }

    private static KafkaTransactionManager managerWithoutProducer(
            KafkaTransactionManager.TransactionLookup transactionLookup) {
        return new KafkaTransactionManager(
                new Properties(),
                (properties, id) -> {
                    throw new AssertionError("This operation must not create a producer");
                },
                transactionLookup);
    }

    private void assertUnknownCommitOutcome(
            Supplier<RuntimeException> commitFailure, boolean interrupted) {
        final TestingProducer producer = new TestingProducer(commitFailure);
        final KafkaTransactionManager failingManager =
                new KafkaTransactionManager(
                        new Properties(),
                        (properties, id) -> producer,
                        TransactionLookups.ongoing(100, 2));

        try {
            final Throwable failure =
                    catchThrowable(
                            () ->
                                    failingManager.commitTransaction(
                                            "localhost:9092", "tx-1", 100, (short) 2));

            assertThat(failure)
                    .isInstanceOf(CommitOutcomeUnknownException.class)
                    .hasMessageContaining("Commit outcome is unknown")
                    .hasMessageContaining("tx-1")
                    .hasMessageContaining("ProducerId: 100")
                    .hasMessageContaining("Epoch: 2")
                    .hasMessageContaining("Retry only the same commit")
                    .hasMessageContaining(
                            "same transactional ID, producer ID, epoch and transaction protocol")
                    .hasMessageContaining("Protocol: v1")
                    .hasMessageContaining("do not abort")
                    .hasCause(producer.commitFailure);
            assertThat(Thread.currentThread().isInterrupted()).isEqualTo(interrupted);
            assertThat(producer.getProducerId()).isEqualTo(100);
            assertThat(producer.getEpoch()).isEqualTo((short) 2);
            assertThat(producer.commitAttempts).isEqualTo(1);
            assertThat(producer.isClosed()).isTrue();
        } finally {
            Thread.interrupted();
            producer.close();
        }
    }

    private static class TestingProducer extends FlinkKafkaInternalProducer<byte[], byte[]> {
        private final Supplier<RuntimeException> commitFailureSupplier;
        private RuntimeException commitFailure;
        private Supplier<RuntimeException> closeFailure = () -> null;
        private int commitAttempts;

        private TestingProducer(Supplier<RuntimeException> commitFailureSupplier) {
            super(
                    new KafkaTransactionManager().createProducerProperties("localhost:1", "tx-1"),
                    "tx-1");
            this.commitFailureSupplier = commitFailureSupplier;
        }

        @Override
        public void commitTransaction() {
            commitAttempts++;
            commitFailure = commitFailureSupplier.get();
            if (commitFailure != null) {
                throw commitFailure;
            }
        }

        @Override
        public void initTransactions() {
            throw new AssertionError("Commit recovery must not fence the previous producer");
        }

        @Override
        public void abortTransaction() {
            throw new AssertionError("An uncertain commit must never be aborted");
        }

        @Override
        public void close() {
            final RuntimeException failure = closeFailure.get();
            // Closing Kafka's sender thread may consume the interrupt before the manager catches
            // it.
            Thread.interrupted();
            super.close();
            if (failure != null) {
                throw failure;
            }
        }
    }
}
