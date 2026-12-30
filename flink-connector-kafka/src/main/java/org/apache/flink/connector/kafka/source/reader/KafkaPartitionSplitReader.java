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

package org.apache.flink.connector.kafka.source.reader;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** A {@link SplitReader} implementation that reads records from Kafka partitions. */
@Internal
public class KafkaPartitionSplitReader
        implements SplitReader<ConsumerRecord<byte[], byte[]>, KafkaPartitionSplit> {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaPartitionSplitReader.class);
    // The commit returns once Kafka acknowledges it, and only an unreachable group coordinator
    // makes it delay closing the consumer by this long. The reader waits for its fetcher to close
    // for at most source.reader.close.timeout, 30 seconds by default.
    private static final Duration COMMIT_ON_CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final Properties consumerProps;
    private final Map<TopicPartition, Long> stoppingOffsets;
    private final String groupId;
    private final int subtaskId;
    private final Duration pollTimeout;

    private final KafkaSourceReaderMetrics kafkaSourceReaderMetrics;

    /**
     * The Kafka consumer. Created lazily on the first thread that actually uses it — the split
     * fetcher thread — rather than on the thread constructing this reader (the source-reader or
     * checkpoint thread). {@link KafkaConsumer} is not thread-safe, so it must live on the thread
     * that uses it (FLINK-36434). Only ever written by {@link #ensureConsumer()} on the fetcher
     * thread; {@code volatile} solely for the cross-thread reads in {@link #wakeUp()} and {@link
     * #close()}.
     */
    @Nullable private volatile KafkaConsumer<byte[], byte[]> consumer;

    // Set by the task thread before the fetcher shuts down, taken by the fetcher thread in close().
    private final AtomicReference<OffsetsToCommitOnClose> offsetsToCommitOnClose =
            new AtomicReference<>(OffsetsToCommitOnClose.NONE);

    // Tracking empty splits that has not been added to finished splits in fetch()
    private final Set<String> emptySplits = new HashSet<>();

    // Offset of the last record that fetch() handed to the source reader, per partition
    final Map<TopicPartition, Long> lastFetchedOffsets = new HashMap<>();

    // Consumer position observed at the end of the most recent fetch(), per partition.
    final Map<TopicPartition, Long> lastKnownPositions = new HashMap<>();

    // Offset most recently sent to Kafka in a commit, per assigned partition. Recorded when the
    // commit is sent (instead of when it completes) so later commits won't overtake commits in
    // flight with a lower offset.
    // If a commit fails, a later checkpoint with an offset lower than this won't be committed, so
    // the committed offset is only updated again once a checkpoint reaches it.
    final Map<TopicPartition, Long> lastCommittedOffsets = new HashMap<>();

    public KafkaPartitionSplitReader(
            Properties props,
            SourceReaderContext context,
            KafkaSourceReaderMetrics kafkaSourceReaderMetrics) {
        this(props, context, kafkaSourceReaderMetrics, null);
    }

    public KafkaPartitionSplitReader(
            Properties props,
            SourceReaderContext context,
            KafkaSourceReaderMetrics kafkaSourceReaderMetrics,
            String rackIdSupplier) {
        this.subtaskId = context.getIndexOfSubtask();
        this.kafkaSourceReaderMetrics = kafkaSourceReaderMetrics;
        // Parsed eagerly so that an invalid value fails at construction rather than on the
        // fetcher thread when the consumer is first used.
        this.pollTimeout = parsePollTimeout(props);
        Properties consumerProps = new Properties();
        consumerProps.putAll(props);
        consumerProps.setProperty(ConsumerConfig.CLIENT_ID_CONFIG, createConsumerClientId(props));
        setConsumerClientRack(consumerProps, rackIdSupplier);
        this.consumerProps = consumerProps;
        this.stoppingOffsets = new HashMap<>();
        this.groupId = consumerProps.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
    }

    /**
     * Returns the consumer, creating it on the calling thread on first use.
     *
     * <p>The reader is constructed on the source-reader (or, when a fetcher is re-created for an
     * offset commit, the checkpoint) thread, while the consumer is used almost exclusively on the
     * split fetcher thread. Creating the consumer eagerly in the constructor therefore puts it on
     * the wrong thread. All consumer-touching {@link SplitReader} methods run on the fetcher
     * thread, so deferring creation to the first such call keeps construction and use on the same
     * thread. The only cross-thread entry point remains {@link #wakeUp()}, which is the one call
     * {@link KafkaConsumer} documents as thread-safe.
     */
    private KafkaConsumer<byte[], byte[]> ensureConsumer() {
        // Single-writer: only the fetcher thread calls this, so the creation branch needs no
        // guard; the field is volatile solely for the cross-thread reads in wakeUp() and close().
        KafkaConsumer<byte[], byte[]> currentConsumer = this.consumer;
        if (currentConsumer == null) {
            currentConsumer = createConsumer(consumerProps);
            // Published before metric registration: if registration throws, close() still sees
            // the consumer and releases it instead of leaking it.
            this.consumer = currentConsumer;
            maybeRegisterKafkaConsumerMetrics(
                    consumerProps, kafkaSourceReaderMetrics, currentConsumer);
            kafkaSourceReaderMetrics.registerNumBytesIn(currentConsumer);
        }
        return currentConsumer;
    }

    /**
     * Creates the {@link KafkaConsumer}. Overridable by same-package tests to observe creation.
     *
     * <p>Deliberately not annotated with {@code @VisibleForTesting}: the freezing ArchUnit rule
     * flags new uses of the internal annotation in connector production code.
     */
    KafkaConsumer<byte[], byte[]> createConsumer(Properties consumerProps) {
        return new KafkaConsumer<>(consumerProps);
    }

    @Override
    public RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>> fetch() throws IOException {
        final KafkaConsumer<byte[], byte[]> consumer = ensureConsumer();
        ConsumerRecords<byte[], byte[]> consumerRecords;
        try {
            consumerRecords = consumer.poll(pollTimeout);
        } catch (WakeupException e) {
            return emptyBatchWithFinishedSplits();
        } catch (IllegalStateException e) {
            if (!consumer.assignment().isEmpty()) {
                // The consumer may have advanced past records that this poll did not return.
                throw e;
            }
            // Empty splits can leave the consumer with no assigned partitions (FLINK-27041).
            return emptyBatchWithFinishedSplits();
        }
        KafkaPartitionSplitRecords recordsBySplits =
                new KafkaPartitionSplitRecords(consumerRecords, kafkaSourceReaderMetrics);
        List<TopicPartition> finishedPartitions = new ArrayList<>();
        for (TopicPartition tp : consumer.assignment()) {
            long stoppingOffset = getStoppingOffset(tp);
            long consumerPosition =
                    getConsumerPosition(consumer, tp, "retrieving consumer position");
            lastKnownPositions.put(tp, consumerPosition);
            // Stop fetching when the consumer's position reaches the stoppingOffset.
            // Control messages may follow the last record; therefore, using the last record's
            // offset as a stopping condition could result in indefinite blocking.
            if (consumerPosition >= stoppingOffset) {
                LOG.debug(
                        "Position of {}: {}, has reached stopping offset: {}",
                        tp,
                        consumerPosition,
                        stoppingOffset);
                recordsBySplits.setPartitionStoppingOffset(tp, stoppingOffset);
                finishSplitAtRecord(
                        tp, stoppingOffset, consumerPosition, finishedPartitions, recordsBySplits);
            }
        }

        // Only track non-empty partition's record lag if it never appears before
        consumerRecords
                .partitions()
                .forEach(
                        trackTp -> {
                            kafkaSourceReaderMetrics.maybeAddRecordsLagMetric(consumer, trackTp);
                        });

        trackLastFetchedRecordOffsets(consumerRecords);

        markEmptySplitsAsFinished(recordsBySplits);

        // Unassign the partitions that has finished.
        if (!finishedPartitions.isEmpty()) {
            finishedPartitions.forEach(kafkaSourceReaderMetrics::removeRecordsLagMetric);
            unassignPartitions(consumer, finishedPartitions);
        }

        // Update numBytesIn
        kafkaSourceReaderMetrics.updateNumBytesInCounter();

        return recordsBySplits;
    }

    private KafkaPartitionSplitRecords emptyBatchWithFinishedSplits() {
        final KafkaPartitionSplitRecords recordsBySplits =
                new KafkaPartitionSplitRecords(ConsumerRecords.empty(), kafkaSourceReaderMetrics);
        markEmptySplitsAsFinished(recordsBySplits);
        return recordsBySplits;
    }

    private void markEmptySplitsAsFinished(KafkaPartitionSplitRecords recordsBySplits) {
        // Some splits are discovered as empty when handling split additions. These splits should be
        // added to finished splits to clean up states in split fetcher and source reader.
        if (!emptySplits.isEmpty()) {
            recordsBySplits.finishedSplits.addAll(emptySplits);
            emptySplits.clear();
        }
    }

    @Override
    public void handleSplitsChanges(SplitsChange<KafkaPartitionSplit> splitsChange) {
        // Get all the partition assignments and stopping offsets.
        if (!(splitsChange instanceof SplitsAddition)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "The SplitChange type of %s is not supported.",
                            splitsChange.getClass()));
        }
        final KafkaConsumer<byte[], byte[]> consumer = ensureConsumer();

        // Assignment.
        List<TopicPartition> newPartitionAssignments = new ArrayList<>();
        // Starting offsets.
        Map<TopicPartition, Long> partitionsStartingFromSpecifiedOffsets = new HashMap<>();
        List<TopicPartition> partitionsStartingFromEarliest = new ArrayList<>();
        List<TopicPartition> partitionsStartingFromLatest = new ArrayList<>();
        // Stopping offsets.
        List<TopicPartition> partitionsStoppingAtLatest = new ArrayList<>();
        Set<TopicPartition> partitionsStoppingAtCommitted = new HashSet<>();

        // Parse the starting and stopping offsets.
        splitsChange
                .splits()
                .forEach(
                        s -> {
                            newPartitionAssignments.add(s.getTopicPartition());
                            parseStartingOffsets(
                                    s,
                                    partitionsStartingFromEarliest,
                                    partitionsStartingFromLatest,
                                    partitionsStartingFromSpecifiedOffsets);
                            parseStoppingOffsets(
                                    s, partitionsStoppingAtLatest, partitionsStoppingAtCommitted);
                            // Track the new topic partition in metrics
                            kafkaSourceReaderMetrics.registerTopicPartition(s.getTopicPartition());
                        });

        // Assign new partitions.
        newPartitionAssignments.addAll(consumer.assignment());
        consumer.assign(newPartitionAssignments);

        // Seek on the newly assigned partitions to their stating offsets.
        seekToStartingOffsets(
                consumer,
                partitionsStartingFromEarliest,
                partitionsStartingFromLatest,
                partitionsStartingFromSpecifiedOffsets);
        // Setup the stopping offsets.
        acquireAndSetStoppingOffsets(
                consumer, partitionsStoppingAtLatest, partitionsStoppingAtCommitted);

        // After acquiring the starting and stopping offsets, remove the empty splits if necessary.
        removeEmptySplits(consumer);

        maybeLogSplitChangesHandlingResult(consumer, splitsChange);
    }

    @Override
    public void wakeUp() {
        // The only method called from a thread other than the fetcher thread, relying on
        // KafkaConsumer.wakeup() being the one documented thread-safe consumer call.
        //
        // wakeUp() only ever targets a running fetch task (see SplitReader#wakeUp javadoc), which
        // the base SplitFetcher can only schedule after handleSplitsChanges() — and therefore
        // ensureConsumer() — has run at least once on the fetcher thread. So the consumer is
        // always non-null here in practice; a pre-creation wakeup has nothing to interrupt and is
        // safely dropped. Note this leans on an implementation invariant of
        // SplitFetcher/AddSplitsTask rather than a documented contract beyond wakeUp()'s own
        // javadoc scoping.
        KafkaConsumer<byte[], byte[]> currentConsumer = this.consumer;
        if (currentConsumer != null) {
            currentConsumer.wakeup();
        }
    }

    @Override
    public void close() throws Exception {
        try {
            maybeCommitOffsetsOnClose();
        } finally {
            KafkaConsumer<byte[], byte[]> currentConsumer = this.consumer;
            if (currentConsumer != null) {
                currentConsumer.close();
            }
        }
    }

    @Override
    public void pauseOrResumeSplits(
            Collection<KafkaPartitionSplit> splitsToPause,
            Collection<KafkaPartitionSplit> splitsToResume) {
        final KafkaConsumer<byte[], byte[]> consumer = ensureConsumer();
        // Filter against current assignment to avoid IllegalStateException when a partition
        // was concurrently unassigned by fetch() or removeEmptySplits().
        Set<TopicPartition> assigned = consumer.assignment();
        List<TopicPartition> toResume = new ArrayList<>();
        for (KafkaPartitionSplit split : splitsToResume) {
            TopicPartition tp = split.getTopicPartition();
            if (assigned.contains(tp)) {
                toResume.add(tp);
            } else {
                LOG.warn("Skipping resume for unassigned partition {}", tp);
            }
        }
        List<TopicPartition> toPause = new ArrayList<>();
        for (KafkaPartitionSplit split : splitsToPause) {
            TopicPartition tp = split.getTopicPartition();
            if (assigned.contains(tp)) {
                toPause.add(tp);
            } else {
                LOG.warn("Skipping pause for unassigned partition {}", tp);
            }
        }
        consumer.resume(toResume);
        consumer.pause(toPause);
    }

    // ---------------

    /**
     * Commits the offsets of a completed checkpoint to Kafka.
     *
     * @param offsetsToCommit offsets that the checkpoint holds for its partitions
     * @param partitionsWithoutOffset partitions whose split had not emitted any record when the
     *     checkpoint was taken, so the checkpoint holds no offset for them, only a starting offset
     *     placeholder such as {@link KafkaPartitionSplit#EARLIEST_OFFSET}
     * @param offsetCommitCallback called with offsets that were committed
     */
    public void notifyCheckpointComplete(
            Map<TopicPartition, OffsetAndMetadata> offsetsToCommit,
            Set<TopicPartition> partitionsWithoutOffset,
            OffsetCommitCallback offsetCommitCallback) {
        final KafkaConsumer<byte[], byte[]> consumer = ensureConsumer();
        final Map<TopicPartition, OffsetAndMetadata> reconciled =
                reconcileOffsetsToCommit(consumer, offsetsToCommit, partitionsWithoutOffset);
        if (reconciled.isEmpty()) {
            // nothing left to commit after reconciling with the consumer position
            offsetCommitCallback.onComplete(reconciled, null);
            return;
        }
        final Set<TopicPartition> assignment = consumer.assignment();
        reconciled.forEach(
                (tp, offsetAndMetadata) -> {
                    if (assignment.contains(tp)) {
                        lastCommittedOffsets.put(tp, offsetAndMetadata.offset());
                    }
                });
        consumer.commitAsync(reconciled, offsetCommitCallback);
    }

    /**
     * Sets the offsets of a completed checkpoint that {@link #close()} commits synchronously before
     * closing the consumer. They are reconciled with the consumer position as in {@link
     * #notifyCheckpointComplete}.
     *
     * @return false if {@link #close()} has already started and will not commit the offsets.
     */
    public boolean commitOffsetsOnClose(
            Map<TopicPartition, OffsetAndMetadata> offsetsToCommit,
            Set<TopicPartition> partitionsWithoutOffset) {
        final OffsetsToCommitOnClose offsets =
                new OffsetsToCommitOnClose(offsetsToCommit, partitionsWithoutOffset);
        return offsetsToCommitOnClose.getAndUpdate(
                        current -> current == OffsetsToCommitOnClose.CLOSING ? current : offsets)
                != OffsetsToCommitOnClose.CLOSING;
    }

    private void maybeCommitOffsetsOnClose() {
        final OffsetsToCommitOnClose offsets =
                offsetsToCommitOnClose.getAndSet(OffsetsToCommitOnClose.CLOSING);
        if (offsets.isEmpty()) {
            return;
        }
        final Map<TopicPartition, OffsetAndMetadata> reconciled;
        try {
            // A fetcher started only to commit has not created its consumer yet. It has no
            // assignment, so reconciling leaves its offsets as they are.
            final KafkaConsumer<byte[], byte[]> consumer = ensureConsumer();
            // The fetch loop has exited, so the positions that reconciling reads no longer change.
            reconciled =
                    reconcileOffsetsToCommit(
                            consumer, offsets.offsetsToCommit, offsets.partitionsWithoutOffset);
            if (reconciled.isEmpty()) {
                LOG.debug(
                        "No offsets left to commit on close after reconciling {} and positions of {}",
                        offsets.offsetsToCommit,
                        offsets.partitionsWithoutOffset);
                return;
            }
            // Shutting down the fetcher wakes up the consumer, which may leave a pending wakeup.
            retryOnWakeup(
                    () -> {
                        consumer.commitSync(reconciled, COMMIT_ON_CLOSE_TIMEOUT);
                        return null;
                    },
                    "committing offsets on close");
        } catch (RuntimeException e) {
            // As for the commits on checkpoint, a failed commit does not break the job.
            kafkaSourceReaderMetrics.recordFailedCommit();
            LOG.warn("Failed to commit consumer offsets {} on close", offsets.offsetsToCommit, e);
            return;
        }
        // Unlike the commits on checkpoint, this skips the committed offset gauges: they are
        // unregistered with the task, and they throw for a partition whose split this reader never
        // handled.
        kafkaSourceReaderMetrics.recordSucceededCommit();
        LOG.info("Committed consumer offsets {} on close", reconciled);
    }

    @VisibleForTesting
    KafkaConsumer<byte[], byte[]> consumer() {
        return ensureConsumer();
    }

    @VisibleForTesting
    Duration getPollTimeout() {
        return pollTimeout;
    }

    // --------------- private helper method ----------------------

    private static Duration parsePollTimeout(Properties props) {
        long pollTimeoutMs =
                KafkaSourceOptions.getOption(
                        props, KafkaSourceOptions.POLL_TIMEOUT_MS, Long::parseLong);
        // KafkaConsumer#poll only rejects negative timeouts, so validate the same bound here. Doing
        // it eagerly turns a misconfiguration into a readable error instead of an exception thrown
        // from the split fetcher thread on the first poll.
        Preconditions.checkArgument(
                pollTimeoutMs >= 0,
                "Property %s should not be negative, but is %s",
                KafkaSourceOptions.POLL_TIMEOUT_MS.key(),
                pollTimeoutMs);
        return Duration.ofMillis(pollTimeoutMs);
    }

    /**
     * This Method performs Null and empty Rack Id validation and sets the rack id to the
     * client.rack Consumer Config.
     *
     * @param consumerProps Consumer Property.
     * @param rackId Rack Id's.
     */
    @VisibleForTesting
    void setConsumerClientRack(Properties consumerProps, String rackId) {
        if (rackId != null && !rackId.isEmpty()) {
            consumerProps.setProperty(ConsumerConfig.CLIENT_RACK_CONFIG, rackId);
        }
    }

    // The helpers below take the consumer their entry point (fetch() / handleSplitsChanges())
    // already ensured, so consumer creation stays confined to the SplitReader entry points.
    private long getConsumerPosition(
            KafkaConsumer<byte[], byte[]> consumer, TopicPartition tp, String msg) {
        return retryOnWakeup(() -> consumer.position(tp), msg);
    }

    private void trackLastFetchedRecordOffsets(ConsumerRecords<byte[], byte[]> consumerRecords) {
        for (TopicPartition tp : consumerRecords.partitions()) {
            List<ConsumerRecord<byte[], byte[]>> partitionRecords = consumerRecords.records(tp);
            if (!partitionRecords.isEmpty()) {
                lastFetchedOffsets.put(
                        tp, partitionRecords.get(partitionRecords.size() - 1).offset());
            }
        }
    }

    /**
     * Advances the offsets to commit over the entries that the Kafka consumer read but never
     * delivered, such as transaction control markers and records of aborted transactions.
     *
     * <p>{@link KafkaRecordEmitter} derives the offset to commit from the records it receives, so
     * the offset stops at the first entry that Kafka does not deliver, for as long as the partition
     * is idle. The consumer's own position accounts for those entries, so it is the offset that
     * external tooling expects to see.
     *
     * <p>This relies on {@link #lastKnownPositions}, populated as a side effect of the regular
     * {@link #fetch()} poll loop, rather than querying the consumer for the position again here.
     * {@link #notifyCheckpointComplete} runs on this same split fetcher thread, but at a point
     * outside that poll loop, so this allows us to avoid a separate blocking call to the consumer.
     *
     * <p>A partition that has never delivered a record (e.g. a partition with only aborted
     * transactions) never gets an offset in the checkpoint when its split starts from a placeholder
     * such as {@link KafkaPartitionSplit#EARLIEST_OFFSET}. Such partitions are committed at the
     * consumer position, as long as no record has been fetched for them. The checkpoint may not
     * include a fetched record yet, and committing the position would skip over it.
     *
     * <p>Offsets are only progressed while no newer records have been fetched, so later checkpoints
     * can hold the same offset as an earlier one and yet not be advanced as far. Offsets lower than
     * the one last committed for a partition will be left out, so that the committed offset never
     * moves backwards.
     */
    private Map<TopicPartition, OffsetAndMetadata> reconcileOffsetsToCommit(
            KafkaConsumer<byte[], byte[]> consumer,
            Map<TopicPartition, OffsetAndMetadata> offsetsToCommit,
            Set<TopicPartition> partitionsWithoutOffset) {
        Map<TopicPartition, OffsetAndMetadata> reconciled = new HashMap<>(offsetsToCommit);
        Set<TopicPartition> assignment = consumer.assignment();
        offsetsToCommit.forEach(
                (tp, offsetAndMetadata) -> {
                    if (!assignment.contains(tp) || stoppingOffsets.containsKey(tp)) {
                        return;
                    }
                    Long lastFetchedOffset = lastFetchedOffsets.get(tp);
                    if (lastFetchedOffset != null
                            && offsetAndMetadata.offset() != lastFetchedOffset + 1) {
                        return;
                    }
                    Long position = lastKnownPositions.get(tp);
                    if (position != null && position > offsetAndMetadata.offset()) {
                        LOG.debug(
                                "Advancing offset to commit for {} from {} to the consumer position {}.",
                                tp,
                                offsetAndMetadata.offset(),
                                position);
                        reconciled.put(
                                tp, new OffsetAndMetadata(position, offsetAndMetadata.metadata()));
                    }
                });
        partitionsWithoutOffset.forEach(
                tp -> {
                    if (!assignment.contains(tp)
                            || stoppingOffsets.containsKey(tp)
                            || lastFetchedOffsets.containsKey(tp)) {
                        return;
                    }
                    Long position = lastKnownPositions.get(tp);
                    if (position != null) {
                        LOG.debug(
                                "Committing the consumer position {} for {} which has not delivered any records.",
                                position,
                                tp);
                        reconciled.put(tp, new OffsetAndMetadata(position));
                    }
                });
        reconciled
                .entrySet()
                .removeIf(
                        entry -> {
                            Long lastCommittedOffset = lastCommittedOffsets.get(entry.getKey());
                            return lastCommittedOffset != null
                                    && entry.getValue().offset() < lastCommittedOffset;
                        });
        return reconciled;
    }

    private void parseStartingOffsets(
            KafkaPartitionSplit split,
            List<TopicPartition> partitionsStartingFromEarliest,
            List<TopicPartition> partitionsStartingFromLatest,
            Map<TopicPartition, Long> partitionsStartingFromSpecifiedOffsets) {
        TopicPartition tp = split.getTopicPartition();
        // Parse starting offsets.
        if (split.getStartingOffset() == KafkaPartitionSplit.EARLIEST_OFFSET) {
            partitionsStartingFromEarliest.add(tp);
        } else if (split.getStartingOffset() == KafkaPartitionSplit.LATEST_OFFSET) {
            partitionsStartingFromLatest.add(tp);
        } else if (split.getStartingOffset() == KafkaPartitionSplit.COMMITTED_OFFSET) {
            // Do nothing here, the consumer will first try to get the committed offsets of
            // these partitions by default.
        } else {
            partitionsStartingFromSpecifiedOffsets.put(tp, split.getStartingOffset());
        }
    }

    private void parseStoppingOffsets(
            KafkaPartitionSplit split,
            List<TopicPartition> partitionsStoppingAtLatest,
            Set<TopicPartition> partitionsStoppingAtCommitted) {
        TopicPartition tp = split.getTopicPartition();
        split.getStoppingOffset()
                .ifPresent(
                        stoppingOffset -> {
                            if (stoppingOffset >= 0) {
                                stoppingOffsets.put(tp, stoppingOffset);
                            } else if (stoppingOffset == KafkaPartitionSplit.LATEST_OFFSET) {
                                partitionsStoppingAtLatest.add(tp);
                            } else if (stoppingOffset == KafkaPartitionSplit.COMMITTED_OFFSET) {
                                partitionsStoppingAtCommitted.add(tp);
                            } else {
                                // This should not happen.
                                throw new FlinkRuntimeException(
                                        String.format(
                                                "Invalid stopping offset %d for partition %s",
                                                stoppingOffset, tp));
                            }
                        });
    }

    private void seekToStartingOffsets(
            KafkaConsumer<byte[], byte[]> consumer,
            List<TopicPartition> partitionsStartingFromEarliest,
            List<TopicPartition> partitionsStartingFromLatest,
            Map<TopicPartition, Long> partitionsStartingFromSpecifiedOffsets) {

        if (!partitionsStartingFromEarliest.isEmpty()) {
            LOG.trace("Seeking starting offsets to beginning: {}", partitionsStartingFromEarliest);
            consumer.seekToBeginning(partitionsStartingFromEarliest);
        }

        if (!partitionsStartingFromLatest.isEmpty()) {
            LOG.trace("Seeking starting offsets to end: {}", partitionsStartingFromLatest);
            consumer.seekToEnd(partitionsStartingFromLatest);
        }

        if (!partitionsStartingFromSpecifiedOffsets.isEmpty()) {
            LOG.trace(
                    "Seeking starting offsets to specified offsets: {}",
                    partitionsStartingFromSpecifiedOffsets);
            partitionsStartingFromSpecifiedOffsets.forEach(consumer::seek);
        }
    }

    private void acquireAndSetStoppingOffsets(
            KafkaConsumer<byte[], byte[]> consumer,
            List<TopicPartition> partitionsStoppingAtLatest,
            Set<TopicPartition> partitionsStoppingAtCommitted) {
        Map<TopicPartition, Long> endOffset = consumer.endOffsets(partitionsStoppingAtLatest);
        stoppingOffsets.putAll(endOffset);
        if (!partitionsStoppingAtCommitted.isEmpty()) {
            retryOnWakeup(
                            () -> consumer.committed(partitionsStoppingAtCommitted),
                            "getting committed offset as stopping offsets")
                    .forEach(
                            (tp, offsetAndMetadata) -> {
                                Preconditions.checkNotNull(
                                        offsetAndMetadata,
                                        String.format(
                                                "Partition %s should stop at committed offset. "
                                                        + "But there is no committed offset of this partition for group %s",
                                                tp, groupId));
                                stoppingOffsets.put(tp, offsetAndMetadata.offset());
                            });
        }
    }

    private void removeEmptySplits(KafkaConsumer<byte[], byte[]> consumer) {
        List<TopicPartition> emptyPartitions = new ArrayList<>();
        // If none of the partitions have any records,
        for (TopicPartition tp : consumer.assignment()) {
            long startingOffset =
                    getConsumerPosition(
                            consumer, tp, "getting starting offset to check if split is empty");
            if (startingOffset >= getStoppingOffset(tp)) {
                emptyPartitions.add(tp);
            }
        }
        if (!emptyPartitions.isEmpty()) {
            LOG.debug(
                    "These assigning splits are empty and will be marked as finished in later fetch: {}",
                    emptyPartitions);
            // Add empty partitions to empty split set for later cleanup in fetch()
            emptySplits.addAll(
                    emptyPartitions.stream()
                            .map(KafkaPartitionSplit::toSplitId)
                            .collect(Collectors.toSet()));
            // Un-assign partitions from Kafka consumer
            unassignPartitions(consumer, emptyPartitions);
        }
    }

    private void maybeLogSplitChangesHandlingResult(
            KafkaConsumer<byte[], byte[]> consumer,
            SplitsChange<KafkaPartitionSplit> splitsChange) {
        if (LOG.isDebugEnabled()) {
            StringJoiner splitsInfo = new StringJoiner(",");
            Set<TopicPartition> assginment = consumer.assignment();
            for (KafkaPartitionSplit split : splitsChange.splits()) {
                if (!assginment.contains(split.getTopicPartition())) {
                    continue;
                }

                long startingOffset =
                        getConsumerPosition(
                                consumer, split.getTopicPartition(), "logging starting position");

                long stoppingOffset = getStoppingOffset(split.getTopicPartition());
                splitsInfo.add(
                        String.format(
                                "[%s, start:%d, stop: %d]",
                                split.getTopicPartition(), startingOffset, stoppingOffset));
            }
            LOG.debug("SplitsChange handling result: {}", splitsInfo);
        }
    }

    private void unassignPartitions(
            KafkaConsumer<byte[], byte[]> consumer,
            Collection<TopicPartition> partitionsToUnassign) {
        Collection<TopicPartition> newAssignment = new HashSet<>(consumer.assignment());
        newAssignment.removeAll(partitionsToUnassign);
        consumer.assign(newAssignment);
        partitionsToUnassign.forEach(
                tp -> {
                    lastFetchedOffsets.remove(tp);
                    lastKnownPositions.remove(tp);
                    lastCommittedOffsets.remove(tp);
                });
    }

    private String createConsumerClientId(Properties props) {
        String prefix = props.getProperty(KafkaSourceOptions.CLIENT_ID_PREFIX.key());
        return prefix + "-" + subtaskId;
    }

    private void finishSplitAtRecord(
            TopicPartition tp,
            long stoppingOffset,
            long currentOffset,
            List<TopicPartition> finishedPartitions,
            KafkaPartitionSplitRecords recordsBySplits) {
        LOG.debug(
                "{} has reached stopping offset {}, current offset is {}",
                tp,
                stoppingOffset,
                currentOffset);
        finishedPartitions.add(tp);
        recordsBySplits.addFinishedSplit(KafkaPartitionSplit.toSplitId(tp));
    }

    private long getStoppingOffset(TopicPartition tp) {
        return stoppingOffsets.getOrDefault(tp, Long.MAX_VALUE);
    }

    private void maybeRegisterKafkaConsumerMetrics(
            Properties props,
            KafkaSourceReaderMetrics kafkaSourceReaderMetrics,
            KafkaConsumer<?, ?> consumer) {
        final Boolean needToRegister =
                KafkaSourceOptions.getOption(
                        props,
                        KafkaSourceOptions.REGISTER_KAFKA_CONSUMER_METRICS,
                        Boolean::parseBoolean);
        if (needToRegister) {
            kafkaSourceReaderMetrics.registerKafkaConsumerMetrics(consumer);
        }
    }

    /**
     * Catch {@link WakeupException} in Kafka consumer call and retry the invocation on exception.
     *
     * <p>This helper function handles a race condition as below:
     *
     * <ol>
     *   <li>Fetcher thread finishes a {@link KafkaConsumer#poll(Duration)} call
     *   <li>Task thread assigns new splits so invokes {@link #wakeUp()}, then the wakeup is
     *       recorded and held by the consumer
     *   <li>Later fetcher thread invokes {@link #handleSplitsChanges(SplitsChange)}, and
     *       interactions with consumer will throw {@link WakeupException} because of the previously
     *       held wakeup in the consumer
     * </ol>
     *
     * <p>Under this case we need to catch the {@link WakeupException} and retry the operation.
     */
    private <V> V retryOnWakeup(Supplier<V> consumerCall, String description) {
        try {
            return consumerCall.get();
        } catch (WakeupException we) {
            LOG.info(
                    "Caught WakeupException while executing Kafka consumer call for {}. Will retry the consumer call.",
                    description);
            return consumerCall.get();
        }
    }

    // ---------------- private helper class ------------------------

    private static class KafkaPartitionSplitRecords
            implements RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>> {

        private final Set<String> finishedSplits = new HashSet<>();
        private final Map<TopicPartition, Long> stoppingOffsets = new HashMap<>();
        private final ConsumerRecords<byte[], byte[]> consumerRecords;
        private final KafkaSourceReaderMetrics metrics;
        private final Iterator<TopicPartition> splitIterator;
        private Iterator<ConsumerRecord<byte[], byte[]>> recordIterator;
        private TopicPartition currentTopicPartition;
        private Long currentSplitStoppingOffset;

        private KafkaPartitionSplitRecords(
                ConsumerRecords<byte[], byte[]> consumerRecords, KafkaSourceReaderMetrics metrics) {
            this.consumerRecords = consumerRecords;
            this.splitIterator = consumerRecords.partitions().iterator();
            this.metrics = metrics;
        }

        private void setPartitionStoppingOffset(
                TopicPartition topicPartition, long stoppingOffset) {
            stoppingOffsets.put(topicPartition, stoppingOffset);
        }

        private void addFinishedSplit(String splitId) {
            finishedSplits.add(splitId);
        }

        @Nullable
        @Override
        public String nextSplit() {
            if (splitIterator.hasNext()) {
                currentTopicPartition = splitIterator.next();
                recordIterator = consumerRecords.records(currentTopicPartition).iterator();
                currentSplitStoppingOffset =
                        stoppingOffsets.getOrDefault(currentTopicPartition, Long.MAX_VALUE);
                return currentTopicPartition.toString();
            } else {
                currentTopicPartition = null;
                recordIterator = null;
                currentSplitStoppingOffset = null;
                return null;
            }
        }

        @Nullable
        @Override
        public ConsumerRecord<byte[], byte[]> nextRecordFromSplit() {
            Preconditions.checkNotNull(
                    currentTopicPartition,
                    "Make sure nextSplit() did not return null before "
                            + "iterate over the records split.");
            if (recordIterator.hasNext()) {
                final ConsumerRecord<byte[], byte[]> record = recordIterator.next();
                // Only emit records before stopping offset
                if (record.offset() < currentSplitStoppingOffset) {
                    metrics.recordCurrentOffset(currentTopicPartition, record.offset());
                    return record;
                }
            }
            return null;
        }

        @Override
        public Set<String> finishedSplits() {
            return finishedSplits;
        }
    }

    /** The offsets that {@link #close()} commits, handed over by the task thread. */
    private static final class OffsetsToCommitOnClose {
        static final OffsetsToCommitOnClose NONE =
                new OffsetsToCommitOnClose(Collections.emptyMap(), Collections.emptySet());
        // Replaces the offsets to commit on close once close() has taken them.
        static final OffsetsToCommitOnClose CLOSING =
                new OffsetsToCommitOnClose(Collections.emptyMap(), Collections.emptySet());

        final Map<TopicPartition, OffsetAndMetadata> offsetsToCommit;
        final Set<TopicPartition> partitionsWithoutOffset;

        OffsetsToCommitOnClose(
                Map<TopicPartition, OffsetAndMetadata> offsetsToCommit,
                Set<TopicPartition> partitionsWithoutOffset) {
            this.offsetsToCommit = offsetsToCommit;
            this.partitionsWithoutOffset = partitionsWithoutOffset;
        }

        boolean isEmpty() {
            return offsetsToCommit.isEmpty() && partitionsWithoutOffset.isEmpty();
        }
    }
}
