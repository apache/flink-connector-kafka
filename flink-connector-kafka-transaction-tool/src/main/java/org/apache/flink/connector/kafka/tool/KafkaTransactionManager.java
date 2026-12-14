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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.connector.kafka.sink.internal.FlinkKafkaInternalProducer;
import org.apache.flink.util.Preconditions;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeTransactionsOptions;
import org.apache.kafka.clients.admin.DescribeTransactionsResult;
import org.apache.kafka.clients.admin.TransactionDescription;
import org.apache.kafka.clients.admin.TransactionState;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TransactionalIdNotFoundException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Commits or aborts Kafka transactions left open by a Flink job. Keep the job stopped so it cannot
 * reuse the transactional ID during recovery.
 */
@Internal
public final class KafkaTransactionManager {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaTransactionManager.class);

    private final Properties clientProperties;
    private final BiFunction<Properties, String, FlinkKafkaInternalProducer<?, ?>> producerFactory;
    private final TransactionLookup transactionLookup;

    public KafkaTransactionManager() {
        this(new Properties());
    }

    public KafkaTransactionManager(Properties clientProperties) {
        this(clientProperties, FlinkKafkaInternalProducer::new);
    }

    @VisibleForTesting
    KafkaTransactionManager(
            Properties clientProperties,
            BiFunction<Properties, String, FlinkKafkaInternalProducer<?, ?>> producerFactory) {
        this(clientProperties, producerFactory, KafkaTransactionManager::describeWithAdmin);
    }

    @VisibleForTesting
    KafkaTransactionManager(
            Properties clientProperties,
            BiFunction<Properties, String, FlinkKafkaInternalProducer<?, ?>> producerFactory,
            TransactionLookup transactionLookup) {
        this.clientProperties = new Properties();
        this.clientProperties.putAll(
                Preconditions.checkNotNull(clientProperties, "Client properties cannot be null"));
        this.producerFactory = producerFactory;
        this.transactionLookup = transactionLookup;
    }

    /** Resolves a Flink transactional ID to the ID and state on the broker. */
    @FunctionalInterface
    interface TransactionLookup {
        Map.Entry<String, TransactionDescription> describe(
                Properties adminProperties,
                String transactionalId,
                OptionalLong producerId,
                long timeoutMs)
                throws ExecutionException,
                        InterruptedException,
                        java.util.concurrent.TimeoutException;
    }

    /**
     * Fences the previous producer and aborts any open transaction for this transactional ID.
     *
     * <p>Use only IDs that {@link String#trim()} leaves unchanged. Kafka trims the ID when it
     * creates the producer, which can fence a different producer.
     */
    public void abortTransaction(String bootstrapServers, String transactionalId) {
        validateInput(bootstrapServers, transactionalId);
        LOG.info(
                "Attempting to ABORT transaction: '{}' on servers: '{}'",
                transactionalId,
                bootstrapServers);

        final Properties props = createProducerProperties(bootstrapServers, transactionalId);
        final long timeoutMs = maxBlockMs(props);
        final Optional<TransactionDescription> description =
                describeTransaction(
                                bootstrapServers, transactionalId, OptionalLong.empty(), timeoutMs)
                        .map(Map.Entry::getValue);
        if (description.isEmpty()) {
            LOG.warn(
                    "The broker does not support DescribeTransactions; cannot verify whether transactional ID '{}' exists. Fencing will proceed. Verify the target ID and transaction outcome manually.",
                    transactionalId);
        } else if (description.get().state() == TransactionState.ONGOING) {
            LOG.info(
                    "Fencing transactional ID '{}' with state {}, producer ID {} and epoch {}",
                    transactionalId,
                    description.get().state(),
                    description.get().producerId(),
                    description.get().producerEpoch());
        } else {
            LOG.warn(
                    "Transactional ID '{}' has state {}, producer ID {} and epoch {}. Fencing will only advance the producer epoch; it does not change the outcome of an already completed transaction.",
                    transactionalId,
                    description.get().state(),
                    description.get().producerId(),
                    description.get().producerEpoch());
        }

        // initTransactions() fences the old producer even if its transaction has already ended.
        try {
            final KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props);
            completeAndClose(
                    transactionalId,
                    producer::initTransactions,
                    () -> producer.close(Duration.ofMillis(timeoutMs)));
            LOG.info("Successfully fenced transactional ID: {}", transactionalId);
        } catch (Exception e) {
            throw new RuntimeException(
                    String.format("Failed to abort transaction '%s'", transactionalId), e);
        }
    }

    /**
     * Returns empty only if the broker lacks {@code DescribeTransactions} and the operation can
     * proceed without it. An unknown ID is an error.
     */
    private Optional<Map.Entry<String, TransactionDescription>> describeTransaction(
            String bootstrapServers,
            String transactionalId,
            OptionalLong producerId,
            long timeoutMs) {
        final String operation = producerId.isPresent() ? "commit" : "abort";
        try {
            return Optional.of(
                    transactionLookup.describe(
                            createAdminProperties(bootstrapServers),
                            transactionalId,
                            producerId,
                            timeoutMs));
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TransactionalIdNotFoundException) {
                throw new IllegalArgumentException(
                        String.format(
                                "Unknown transactional ID '%s'; %s was not attempted.",
                                transactionalId, operation),
                        e.getCause());
            }
            if (e.getCause() instanceof UnsupportedVersionException) {
                if (producerId.isPresent() && !transactionalId.equals(transactionalId.trim())) {
                    throw new IllegalStateException(
                            String.format(
                                    "The broker does not support DescribeTransactions; cannot resolve the padded transactional ID '%s'; commit was not attempted.",
                                    transactionalId),
                            e.getCause());
                }
                return Optional.empty();
            }
            throw new RuntimeException(
                    String.format(
                            "Cannot verify transactional ID '%s'; %s was not attempted.",
                            transactionalId, operation),
                    e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(
                    String.format(
                            "Interrupted while checking the transactional ID; %s was not attempted.",
                            operation),
                    e);
        } catch (java.util.concurrent.TimeoutException e) {
            throw new RuntimeException(
                    String.format(
                            "Timed out checking the transactional ID; %s was not attempted.",
                            operation),
                    e);
        } catch (KafkaException e) {
            throw new RuntimeException(
                    String.format(
                            "Cannot verify transactional ID '%s'; %s was not attempted.",
                            transactionalId, operation),
                    e);
        }
    }

    private static Map.Entry<String, TransactionDescription> describeWithAdmin(
            Properties adminProperties,
            String transactionalId,
            OptionalLong producerId,
            long timeoutMs)
            throws ExecutionException, InterruptedException, java.util.concurrent.TimeoutException {
        // A fresh Flink producer goes through Kafka's config parser, which trims the ID.
        // A pooled producer sets it literally. Both write the original string to Flink state.
        final String trimmedId = transactionalId.trim();
        final boolean checkBoth = producerId.isPresent() && !transactionalId.equals(trimmedId);
        final List<String> ids =
                checkBoth ? List.of(transactionalId, trimmedId) : List.of(transactionalId);
        final Admin admin = Admin.create(adminProperties);
        try {
            final DescribeTransactionsOptions options =
                    new DescribeTransactionsOptions()
                            .timeoutMs((int) Math.min(timeoutMs, Integer.MAX_VALUE));
            final DescribeTransactionsResult result = admin.describeTransactions(ids, options);
            if (!checkBoth) {
                return Map.entry(
                        transactionalId,
                        result.description(transactionalId).get(timeoutMs, TimeUnit.MILLISECONDS));
            }
            return resolvePaddedId(result::description, ids, producerId.getAsLong(), timeoutMs);
        } finally {
            admin.close(Duration.ZERO);
        }
    }

    @VisibleForTesting
    static Map.Entry<String, TransactionDescription> resolvePaddedId(
            Function<String, Future<TransactionDescription>> descriptions,
            List<String> ids,
            long producerId,
            long timeoutMs)
            throws ExecutionException, InterruptedException, java.util.concurrent.TimeoutException {
        final long start = System.nanoTime();
        Map.Entry<String, TransactionDescription> otherProducer = null;
        ExecutionException lookupFailure = null;
        java.util.concurrent.TimeoutException waitTimeout = null;
        for (String id : ids) {
            final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            final TransactionDescription description;
            try {
                description =
                        descriptions
                                .apply(id)
                                .get(Math.max(0, timeoutMs - elapsedMs), TimeUnit.MILLISECONDS);
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TransactionalIdNotFoundException)) {
                    lookupFailure = e;
                }
                continue;
            } catch (java.util.concurrent.TimeoutException e) {
                // The other lookup was submitted in the same batch and may already have completed.
                waitTimeout = e;
                continue;
            } catch (CancellationException e) {
                lookupFailure = new ExecutionException(e);
                continue;
            }
            if (description.producerId() == producerId) {
                return Map.entry(id, description);
            }
            if (otherProducer != null) {
                throw new IllegalStateException(
                        String.format(
                                "Both transactional IDs '%s' and '%s' exist, but neither has producer ID %d; commit was not attempted.",
                                otherProducer.getKey(), id, producerId));
            }
            otherProducer = Map.entry(id, description);
        }
        if (lookupFailure != null) {
            throw lookupFailure;
        }
        if (waitTimeout != null) {
            throw waitTimeout;
        }
        if (otherProducer != null) {
            // A V2 epoch rollover may have changed the producer ID.
            return otherProducer;
        }
        throw new IllegalArgumentException(
                String.format(
                        "Unknown transactional ID '%s' (also checked '%s'), so commit was not attempted.",
                        ids.get(0), ids.get(1)));
    }

    private static long maxBlockMs(Properties producerProperties) {
        return new AbstractConfig(ProducerConfig.configDef(), producerProperties, false)
                .getLong(ProducerConfig.MAX_BLOCK_MS_CONFIG);
    }

    /**
     * Commits with V1, which leaves the producer epoch unchanged.
     *
     * @see #commitTransaction(String, String, long, short, boolean)
     */
    public void commitTransaction(
            String bootstrapServers, String transactionalId, long producerId, short epoch) {
        commitTransaction(bootstrapServers, transactionalId, producerId, epoch, false);
    }

    /**
     * Commits a transaction using the IDs and epoch from the Flink checkpoint. If Kafka reports a
     * matching commit in progress or already complete, this method may return without sending
     * another commit.
     *
     * <p>Use V2 only if the original transaction used V2. Otherwise, a later commit can look like a
     * successful retry.
     *
     * <p>If the commit times out or is interrupted, Kafka may still complete it. Retry only the
     * same commit with the same protocol. Never abort after an uncertain commit.
     */
    public void commitTransaction(
            String bootstrapServers,
            String transactionalId,
            long producerId,
            short epoch,
            boolean useTransactionV2) {
        validateInput(bootstrapServers, transactionalId);
        Preconditions.checkArgument(producerId >= 0, "Producer ID must be non-negative");
        Preconditions.checkArgument(epoch >= 0, "Epoch must be non-negative");

        LOG.info(
                "Attempting to RESUME and COMMIT transaction: '{}' (PID: {}, Epoch: {}) on servers: '{}'",
                transactionalId,
                producerId,
                epoch,
                bootstrapServers);

        final Properties props = createProducerProperties(bootstrapServers, transactionalId);
        final Optional<Map.Entry<String, TransactionDescription>> description =
                describeTransaction(
                        bootstrapServers,
                        transactionalId,
                        OptionalLong.of(producerId),
                        maxBlockMs(props));
        final String brokerId = description.map(Map.Entry::getKey).orElse(transactionalId);
        if (!brokerId.equals(transactionalId)) {
            LOG.info(
                    "Checkpoint transactional ID '{}' resolves to broker ID '{}'.",
                    transactionalId,
                    brokerId);
        }
        if (description.isEmpty()) {
            LOG.warn(
                    "The broker does not support DescribeTransactions; cannot check the state of transactional ID '{}'. The commit will be sent without that check. Verify the transaction outcome manually.",
                    transactionalId);
        } else if (!isCommitRequired(
                brokerId, producerId, epoch, useTransactionV2, description.get().getValue())) {
            return;
        }

        boolean commitAttempted = false;
        boolean acknowledged = false;
        props.setProperty(ProducerConfig.TRANSACTIONAL_ID_CONFIG, brokerId);
        try (FlinkKafkaInternalProducer<?, ?> producer = producerFactory.apply(props, brokerId)) {
            if (!brokerId.equals(brokerId.trim())) {
                // Restore the whitespace Kafka trimmed when it created the producer.
                producer.setTransactionId(brokerId);
            }
            producer.resumeTransaction(producerId, epoch, useTransactionV2);
            commitAttempted = true;
            producer.commitTransaction();
            acknowledged = true;
        } catch (RuntimeException e) {
            if (e instanceof InterruptException) {
                Thread.currentThread().interrupt();
            }
            if (!commitAttempted) {
                throw new RuntimeException(
                        String.format(
                                "Failed to prepare transaction '%s'. This invocation did not attempt to commit.",
                                transactionalId),
                        e);
            }
            if (!acknowledged) {
                if (e instanceof TimeoutException || e instanceof InterruptException) {
                    throw new CommitOutcomeUnknownException(
                            String.format(
                                    "Commit outcome is unknown for transaction '%s' (ProducerId: %d, Epoch: %d, Protocol: %s). Kafka may still complete the commit. Retry only the same commit with the same transactional ID, producer ID, epoch and transaction protocol; do not abort the transaction.",
                                    transactionalId,
                                    producerId,
                                    epoch,
                                    useTransactionV2 ? "v2" : "v1"),
                            e);
                }
                final String hint =
                        e instanceof ProducerFencedException && !useTransactionV2
                                ? " A V1 retry can be fenced if the transaction was already committed using V2."
                                : "";
                throw new RuntimeException(
                        String.format(
                                "Failed to commit transaction '%s' (ProducerId: %d, Epoch: %d, Protocol: %s).%s",
                                transactionalId,
                                producerId,
                                epoch,
                                useTransactionV2 ? "v2" : "v1",
                                hint),
                        e);
            }
            logCloseFailure(transactionalId, e);
        }
        LOG.info("Successfully committed transaction: {}", brokerId);
    }

    /** Kafka acknowledges duplicate commits. Check the broker state before sending another one. */
    private static boolean isCommitRequired(
            String transactionalId,
            long producerId,
            short epoch,
            boolean useTransactionV2,
            TransactionDescription description) {
        final TransactionState state = description.state();
        final boolean sameProducer = description.producerId() == producerId;
        if (state == TransactionState.ONGOING
                && sameProducer
                && description.producerEpoch() == epoch) {
            return true;
        }

        final boolean committing =
                state == TransactionState.PREPARE_COMMIT
                        || state == TransactionState.COMPLETE_COMMIT;
        // A V1 commit keeps the producer epoch. A V2 commit advances it by one.
        final int committedEpoch = useTransactionV2 ? epoch + 1 : epoch;
        if (committing && sameProducer && description.producerEpoch() == committedEpoch) {
            LOG.warn(
                    "Transactional ID '{}' already has state {} with producer ID {} and epoch {}. No commit was sent. Kafka does not record which transaction produced this state, so confirm that no later transaction used this transactional ID.",
                    transactionalId,
                    state,
                    description.producerId(),
                    description.producerEpoch());
            return false;
        }
        if (useTransactionV2
                && state == TransactionState.COMPLETE_COMMIT
                && epoch == Short.MAX_VALUE - 1
                && !sameProducer
                && description.producerEpoch() == 0) {
            // DescribeTransactions omits the previous producer ID after a V2 epoch rollover.
            // The coordinator checks it against the original ID in the retried EndTxn request.
            LOG.info(
                    "Retrying the V2 commit for transactional ID '{}' so the coordinator can verify producer ID {} after a possible epoch rollover.",
                    transactionalId,
                    producerId);
            return true;
        }

        final String hint =
                committing
                                && sameProducer
                                && !useTransactionV2
                                && description.producerEpoch() == epoch + 1
                        ? " A V2 commit advances the epoch by one, so this transaction was possibly already committed using V2."
                        : "";
        throw new IllegalStateException(
                String.format(
                        "Transactional ID '%s' has state %s with producer ID %d and epoch %d. This is not an ongoing transaction with producer ID %d and epoch %d (protocol %s), so the commit was not attempted.%s",
                        transactionalId,
                        state,
                        description.producerId(),
                        description.producerEpoch(),
                        producerId,
                        epoch,
                        useTransactionV2 ? "v2" : "v1",
                        hint));
    }

    private static void completeAndClose(
            String transactionalId, Runnable operation, AutoCloseable producer) throws Exception {
        boolean acknowledged = false;
        try (producer) {
            operation.run();
            acknowledged = true;
        } catch (Exception e) {
            if (!acknowledged) {
                throw e;
            }
            if (e instanceof InterruptException) {
                Thread.currentThread().interrupt();
            }
            logCloseFailure(transactionalId, e);
        }
    }

    private static void logCloseFailure(String transactionalId, Exception e) {
        LOG.warn(
                "Kafka acknowledged the operation for transactional ID '{}', but closing its producer failed.",
                transactionalId,
                e);
    }

    @VisibleForTesting
    Properties createAdminProperties(String bootstrapServers) {
        final Properties props = createClientProperties(bootstrapServers);
        // Custom SASL callbacks and other plugins may consume keys unknown to Kafka.
        props.keySet()
                .removeIf(
                        key ->
                                ProducerConfig.configNames().contains(key)
                                        && !AdminClientConfig.configNames().contains(key));
        return props;
    }

    @VisibleForTesting
    Properties createProducerProperties(String bootstrapServers, String transactionalId) {
        final Properties props = createClientProperties(bootstrapServers);
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        // Kafka requires serializers even though the tool sends no records.
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        return props;
    }

    private Properties createClientProperties(String bootstrapServers) {
        final Properties props = new Properties();
        props.putAll(clientProperties);
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return props;
    }

    private void validateInput(String bootstrapServers, String transactionalId) {
        Preconditions.checkNotNull(bootstrapServers, "Bootstrap servers cannot be null");
        Preconditions.checkArgument(
                !bootstrapServers.isEmpty(), "Bootstrap servers cannot be empty");

        Preconditions.checkNotNull(transactionalId, "Transactional ID cannot be null");
        Preconditions.checkArgument(!transactionalId.isEmpty(), "Transactional ID cannot be empty");
    }
}
