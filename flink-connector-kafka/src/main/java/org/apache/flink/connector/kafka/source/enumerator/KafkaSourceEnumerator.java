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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.connector.kafka.source.KafkaSourceOptions;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.enumerator.metadata.TopicIntegrityProvider;
import org.apache.flink.connector.kafka.source.enumerator.metadata.TopicMetadataSettable;
import org.apache.flink.connector.kafka.source.enumerator.subscriber.KafkaSubscriber;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.util.FlinkRuntimeException;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.KafkaAdminClient;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.flink.util.CollectionUtil.newLinkedHashMapWithExpectedSize;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.flink.util.Preconditions.checkState;

/**
 * The enumerator class for Kafka source.
 *
 * <p>A core part of the enumerator is handling discovered splits. The following lifecycle applies
 * to splits:
 *
 * <ol>
 *   <li>{@link #getSubscribedTopicPartitions()} initially or periodically retrieves a list of topic
 *       partitions in the worker thread.
 *   <li>Partitions are consolidated in {@link #checkPartitionChanges(Set, Throwable)} in the main
 *       thread.
 *   <li>New partitions will result in new splits, which are initialized through {@link
 *       #initializePartitionSplits(PartitionChange)} where start/offsets are resolved in the worker
 *       thread. Offset resolution happens through the {@link PartitionOffsetsRetrieverImpl} which
 *       communicates with the broker.
 *   <li>The new, initialized splits are put into {@link #unassignedSplits} and {@link
 *       #pendingSplitsByPartition} in {@link #handlePartitionSplitChanges(PartitionSplitChange,
 *       Throwable)} in the main thread.
 *   <li>{@link #assignPendingPartitionSplits(Set)} eventually assigns the pending splits to readers
 *       at which point they are removed from {@link #unassignedSplits} and {@link
 *       #pendingSplitsByPartition} and moved into {@link #assignedSplits} in the main thread.
 *   <li>Checkpointing is performed in the main thread on {@link #unassignedSplits}, {@link
 *       #assignedSplits} and the splits awaiting recovery reassignment.
 *   <li>In case of state migration, the start offset of {@link #unassignedSplits} may not be
 *       initialized, so these partitions are reinjected into the discovery process during {@link
 *       #checkPartitionChanges(Set, Throwable)}.
 * </ol>
 */
@Internal
public class KafkaSourceEnumerator
        implements SplitEnumerator<KafkaPartitionSplit, KafkaSourceEnumState> {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaSourceEnumerator.class);

    private static final Comparator<TopicPartition> PARTITION_ORDER =
            Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition);

    /**
     * Selects the target reader for a split while it is enqueued in pending assignments.
     *
     * <p>The selector is invoked on the coordinator thread. It may be invoked again for the same
     * partition on recovery, for a returned split, and after the parallelism changes.
     */
    @FunctionalInterface
    public interface SplitOwnerSelector {
        int getSplitOwner(KafkaPartitionSplit split, int numReaders);
    }

    private final KafkaSubscriber subscriber;
    private final OffsetsInitializer startingOffsetInitializer;
    private final OffsetsInitializer stoppingOffsetInitializer;
    private final OffsetsInitializer newDiscoveryOffsetsInitializer;
    private final Properties properties;
    private final long partitionDiscoveryIntervalMs;
    private final SplitEnumeratorContext<KafkaPartitionSplit> context;
    private final Boundedness boundedness;

    /** Partitions that have been assigned to readers. */
    private final Map<TopicPartition, KafkaPartitionSplit> assignedSplits;

    /**
     * The splits that have been discovered during initialization but not assigned to readers yet.
     */
    private final Map<TopicPartition, KafkaPartitionSplit> unassignedSplits;

    /** Splits waiting to be assigned, indexed by their physical Kafka partition. */
    private final Map<TopicPartition, KafkaPartitionSplit> pendingSplitsByPartition;

    /** Pending partitions indexed by their owner reader. */
    private final Map<Integer, Set<TopicPartition>> pendingPartitionsByOwner = new HashMap<>();

    /**
     * Owner selected for each pending or assigned partition, empty while the recovery gate is
     * closed. Lookups do not invoke selectors.
     */
    private final Map<TopicPartition, Integer> splitOwners = new HashMap<>();

    /** The parallelism {@link #splitOwners} was computed for, or -1 before the first selection. */
    private int splitOwnersParallelism = -1;

    /** Chooses a reader using the configured strategy or the dynamic source's selector. */
    private final KafkaSplitOwnerAssigner ownerAssigner;

    /** Recovery gate tracking reader-reported and returned splits waiting for reassignment. */
    private final KafkaSourceRecoveryGate recoveryGate;

    /** Bounded readers that have already received the no-more-splits signal. */
    private final Set<Integer> readersWithNoMoreSplits = new HashSet<>();

    /** The consumer group id used for this KafkaSource. */
    private final String consumerGroupId;

    // Lazily instantiated or mutable fields.
    private AdminClient adminClient;

    // This flag will be marked as true if periodically partition discovery is disabled AND the
    // initializing partition discovery has finished.
    private boolean noMoreNewPartitionSplits = false;
    // Set once a discovery result reaches handlePartitionSplitChanges: a non-empty one, or an empty
    // one of a bounded source with one-time discovery. Partitions found after that start from the
    // earliest offset rather than the configured one, so an unbounded source's empty change must
    // not set it.
    private boolean initialDiscoveryFinished;

    private final boolean topicIntegrityCheckEnabled;

    private final TopicIntegrityProvider topicIntegrityProvider;

    public KafkaSourceEnumerator(
            KafkaSubscriber subscriber,
            OffsetsInitializer startingOffsetInitializer,
            OffsetsInitializer stoppingOffsetInitializer,
            Properties properties,
            SplitEnumeratorContext<KafkaPartitionSplit> context,
            Boundedness boundedness) {
        this(
                subscriber,
                startingOffsetInitializer,
                stoppingOffsetInitializer,
                properties,
                context,
                boundedness,
                new KafkaSourceEnumState(Collections.emptySet(), false));
    }

    public KafkaSourceEnumerator(
            KafkaSubscriber subscriber,
            OffsetsInitializer startingOffsetInitializer,
            OffsetsInitializer stoppingOffsetInitializer,
            Properties properties,
            SplitEnumeratorContext<KafkaPartitionSplit> context,
            Boundedness boundedness,
            KafkaSourceEnumState kafkaSourceEnumState) {
        this(
                subscriber,
                startingOffsetInitializer,
                stoppingOffsetInitializer,
                properties,
                context,
                boundedness,
                kafkaSourceEnumState,
                KafkaSplitOwnerAssigner.create(KafkaSplitAssignStrategy.fromProperties(properties)),
                KafkaSourceRecoveryGate.forSource(kafkaSourceEnumState));
    }

    /**
     * Creates a cluster enumerator whose parent handles reader registration reports and selects
     * owners across clusters. The child only receives the reconciled Kafka partition splits.
     */
    public static KafkaSourceEnumerator forDynamicSource(
            KafkaSubscriber subscriber,
            OffsetsInitializer startingOffsetInitializer,
            OffsetsInitializer stoppingOffsetInitializer,
            Properties properties,
            SplitEnumeratorContext<KafkaPartitionSplit> context,
            Boundedness boundedness,
            KafkaSourceEnumState kafkaSourceEnumState,
            SplitOwnerSelector splitOwnerSelector) {
        return new KafkaSourceEnumerator(
                subscriber,
                startingOffsetInitializer,
                stoppingOffsetInitializer,
                properties,
                context,
                boundedness,
                kafkaSourceEnumState,
                splitOwnerSelector::getSplitOwner,
                KafkaSourceRecoveryGate.managedByParent());
    }

    private KafkaSourceEnumerator(
            KafkaSubscriber subscriber,
            OffsetsInitializer startingOffsetInitializer,
            OffsetsInitializer stoppingOffsetInitializer,
            Properties properties,
            SplitEnumeratorContext<KafkaPartitionSplit> context,
            Boundedness boundedness,
            KafkaSourceEnumState kafkaSourceEnumState,
            KafkaSplitOwnerAssigner ownerAssigner,
            KafkaSourceRecoveryGate recoveryGate) {
        this.subscriber = subscriber;
        this.startingOffsetInitializer = startingOffsetInitializer;
        this.stoppingOffsetInitializer = stoppingOffsetInitializer;
        this.newDiscoveryOffsetsInitializer = OffsetsInitializer.earliest();
        this.properties = properties;
        this.context = context;
        this.boundedness = boundedness;
        this.ownerAssigner = ownerAssigner;
        this.recoveryGate = recoveryGate;

        this.partitionDiscoveryIntervalMs =
                KafkaSourceOptions.getOption(
                        properties,
                        KafkaSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS,
                        Long::parseLong);
        this.consumerGroupId = properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
        this.initialDiscoveryFinished = kafkaSourceEnumState.initialDiscoveryFinished();
        this.assignedSplits = indexByPartition(kafkaSourceEnumState.assignedSplits());
        this.unassignedSplits = indexByPartition(kafkaSourceEnumState.unassignedSplits());
        this.pendingSplitsByPartition = new HashMap<>();
        this.topicIntegrityCheckEnabled =
                KafkaSourceOptions.getOption(
                        properties,
                        KafkaSourceOptions.TOPIC_INTEGRITY_CHECK_ENABLED,
                        Boolean::parseBoolean);
        this.topicIntegrityProvider =
                new TopicIntegrityProvider(
                        topicIntegrityCheckEnabled
                                ? kafkaSourceEnumState.trackedTopicIdsByName()
                                : Collections.emptyMap());
        LOG.debug(
                "KafkaSourceEnumerator initialized with assignedSplits: {}, unassignedSplits: {}, "
                        + "initialDiscoveryFinished: {}, topicIntegrityCheckEnabled: {}, trackedTopicIdsByName: {}",
                assignedSplits.keySet(),
                unassignedSplits.keySet(),
                initialDiscoveryFinished,
                topicIntegrityCheckEnabled,
                topicIntegrityProvider.getTrackedTopicIdsByName());
    }

    private static Map<TopicPartition, KafkaPartitionSplit> indexByPartition(
            Collection<KafkaPartitionSplit> splits) {
        return splits.stream()
                .collect(Collectors.toMap(KafkaPartitionSplit::getTopicPartition, e -> e));
    }

    /**
     * Start the enumerator.
     *
     * <p>Depending on {@link #partitionDiscoveryIntervalMs}, the enumerator will trigger a one-time
     * partition discovery, or schedule a callable for discover partitions periodically.
     */
    @Override
    public void start() {
        adminClient = getKafkaAdminClient();
        if (topicIntegrityCheckEnabled && subscriber instanceof TopicMetadataSettable) {
            ((TopicMetadataSettable) subscriber).setTopicMetadataProvider(topicIntegrityProvider);
        }
        startPartitionDiscovery();
    }

    /** Starts partition discovery scheduling and initializes recovery gating. */
    void startPartitionDiscovery() {
        LOG.info(
                "Starting the KafkaSourceEnumerator for consumer group {} with split assignment"
                        + " strategy {}.",
                consumerGroupId,
                ownerAssigner.strategyName());

        // Find splits where the start offset has been initialized but not yet assigned to readers.
        // These splits must not be reinitialized to keep offsets consistent with first discovery.
        final List<KafkaPartitionSplit> preinitializedSplits =
                unassignedSplits.values().stream()
                        .filter(split -> !split.isMigrated())
                        .collect(Collectors.toList());
        if (!preinitializedSplits.isEmpty()) {
            addPartitionSplitChangeToPendingAssignments(preinitializedSplits);
        }
        if (!recoveryGate.isOpen()) {
            // The enumerator may be rebuilt after all readers have registered with no further
            // addReader() call to open the gate. The gate does not wait for the first discovery;
            // partitions discovered later are assigned incrementally.
            openRecoveryGateIfReady();
        }

        if (partitionDiscoveryIntervalMs > 0) {
            LOG.info(
                    "Starting the KafkaSourceEnumerator for consumer group {} "
                            + "with partition discovery interval of {} ms.",
                    consumerGroupId,
                    partitionDiscoveryIntervalMs);
            context.callAsync(
                    this::getSubscribedTopicPartitions,
                    this::checkPartitionChanges,
                    0,
                    partitionDiscoveryIntervalMs);
        } else {
            LOG.info(
                    "Starting the KafkaSourceEnumerator for consumer group {} "
                            + "without periodic partition discovery.",
                    consumerGroupId);
            context.callAsync(this::getSubscribedTopicPartitions, this::checkPartitionChanges);
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        // the kafka source pushes splits eagerly, rather than act upon split requests
    }

    @Override
    public void addSplitsBack(List<KafkaPartitionSplit> splits, int subtaskId) {
        final List<KafkaPartitionSplit> acceptedSplits = filterOutStaleSplits(subtaskId, splits);
        if (recoveryGate.isReassignmentEnabled()) {
            recoveryGate.recordReturnedSplits(acceptedSplits);
        }
        for (KafkaPartitionSplit split : acceptedSplits) {
            unassignedSplits.put(split.getTopicPartition(), split);
            assignedSplits.remove(split.getTopicPartition());
        }
        enqueueSplitsOfReader(acceptedSplits, subtaskId);

        // A returned split may get an owner other than the failed subtask.
        final Set<Integer> owners = new HashSet<>();
        for (KafkaPartitionSplit split : acceptedSplits) {
            final Integer owner = splitOwners.get(split.getTopicPartition());
            if (owner != null) {
                owners.add(owner);
            }
        }
        owners.retainAll(context.registeredReaders().keySet());
        owners.removeAll(readersWithNoMoreSplits);
        if (!owners.isEmpty()) {
            assignPendingPartitionSplits(owners);
        }
    }

    @Override
    public void addReader(int subtaskId) {
        LOG.debug(
                "Adding reader {} to KafkaSourceEnumerator for consumer group {}.",
                subtaskId,
                consumerGroupId);
        readersWithNoMoreSplits.remove(subtaskId);
        if (!recoveryGate.isReassignmentEnabled()) {
            assignPendingPartitionSplits(Collections.singleton(subtaskId));
            return;
        }
        // registeredReaders() may rebuild the map on each call, so read it once per callback.
        final Map<Integer, ReaderInfo> registeredReaders = context.registeredReaders();
        final List<KafkaPartitionSplit> reportedSplits =
                collectReportedSplits(registeredReaders.get(subtaskId));
        if (recoveryGate.isOpen()) {
            if (reportedSplits.isEmpty()) {
                assignPendingPartitionSplits(Collections.singleton(subtaskId));
            } else {
                enqueueSplitsOfReader(reportedSplits, subtaskId);
                assignPendingPartitionSplits(registeredReaders.keySet());
            }
        } else {
            openRecoveryGateIfReady(registeredReaders.keySet());
        }
    }

    /**
     * Enqueues splits returned or reported by a reader. Once a bounded reader received NoMoreSplits
     * it may have finished, so the splits then stay with {@code subtaskId}, whose next attempt has
     * not been signaled yet.
     */
    private void enqueueSplitsOfReader(List<KafkaPartitionSplit> splits, int subtaskId) {
        if (readersWithNoMoreSplits.isEmpty() || !recoveryGate.isOpen()) {
            addPartitionSplitChangeToPendingAssignments(splits);
            return;
        }
        final int numReaders = context.currentParallelism();
        reindexPendingSplitsForParallelism(numReaders);
        for (KafkaPartitionSplit split : splits) {
            enqueuePendingSplit(split, numReaders, subtaskId);
        }
    }

    /**
     * Snapshots one split per partition. A split awaiting assignment is stored as unassigned in
     * place of its assigned marker, with the same precedence as {@link #mergePendingSplits}.
     */
    @Override
    public KafkaSourceEnumState snapshotState(long checkpointId) throws Exception {
        if (pendingSplitsByPartition.isEmpty()
                && !recoveryGate.hasPendingReportedSplits()
                && !recoveryGate.hasPendingReturnedSplits()) {
            // Steady state: assigned and unassigned splits do not overlap.
            return new KafkaSourceEnumState(
                    assignedSplits.values(),
                    unassignedSplits.values(),
                    initialDiscoveryFinished,
                    topicIntegrityProvider.getTrackedTopicIdsByName());
        }
        final Map<TopicPartition, KafkaPartitionSplit> splitsToAssign =
                mergePendingSplits(unassignedSplits.values());
        final Map<TopicPartition, KafkaPartitionSplit> assignedMarkers =
                new HashMap<>(assignedSplits);
        assignedMarkers.keySet().removeAll(splitsToAssign.keySet());
        return new KafkaSourceEnumState(
                assignedMarkers.values(),
                splitsToAssign.values(),
                initialDiscoveryFinished,
                topicIntegrityProvider.getTrackedTopicIdsByName());
    }

    /** Collects and records the restored splits reported by a reader on registration. */
    private List<KafkaPartitionSplit> collectReportedSplits(@Nullable ReaderInfo readerInfo) {
        if (readerInfo == null) {
            return Collections.emptyList();
        }
        final int subtaskId = readerInfo.getSubtaskId();
        final List<KafkaPartitionSplit> reportedSplits =
                readerInfo.getReportedSplitsOnRegistration();
        if (reportedSplits == null || reportedSplits.isEmpty()) {
            return Collections.emptyList();
        }
        final List<KafkaPartitionSplit> acceptedReportedSplits =
                filterOutStaleSplits(subtaskId, reportedSplits);
        if (acceptedReportedSplits.isEmpty()) {
            return Collections.emptyList();
        }
        LOG.debug(
                "Reader {} reported {} restored split(s) for reassignment: {}",
                subtaskId,
                acceptedReportedSplits.size(),
                acceptedReportedSplits);
        return recoveryGate.recordReportedSplits(acceptedReportedSplits);
    }

    /**
     * A report or returned split from a previous reader must not replace the current owner's
     * offset.
     */
    private List<KafkaPartitionSplit> filterOutStaleSplits(
            int subtaskId, List<KafkaPartitionSplit> splits) {
        if (!recoveryGate.isReassignmentEnabled() || !recoveryGate.isOpen() || splits.isEmpty()) {
            // Before reassignment a reader may legitimately hold another reader's partitions.
            return splits;
        }
        final int numReaders = context.currentParallelism();
        final List<KafkaPartitionSplit> acceptedSplits = new ArrayList<>(splits.size());
        final List<TopicPartition> stalePartitions = new ArrayList<>();
        for (KafkaPartitionSplit split : splits) {
            final TopicPartition partition = split.getTopicPartition();
            if (isKnownPartition(partition)) {
                // Read the recorded owner. Invoking a stateful selector here could move the
                // partition to a different reader than the one it was queued for.
                final int owner = recordedSplitOwner(partition, numReaders);
                if (owner >= 0 && owner != subtaskId) {
                    stalePartitions.add(partition);
                    continue;
                }
            }
            acceptedSplits.add(split);
        }
        if (!stalePartitions.isEmpty()) {
            LOG.info(
                    "Ignoring {} stale split(s) from reader {} because the partitions are already"
                            + " assigned to other readers.",
                    stalePartitions.size(),
                    subtaskId);
            LOG.debug(
                    "Ignoring stale splits from reader {} for partitions: {}",
                    subtaskId,
                    stalePartitions);
        }
        return acceptedSplits;
    }

    /** Selects and records the owner of an enqueued split. The only caller of the selector. */
    private int selectSplitOwner(KafkaPartitionSplit split, int numReaders) {
        resetSplitOwnersOnParallelismChange(numReaders);
        final TopicPartition partition = split.getTopicPartition();
        final int owner = ownerAssigner.assign(split, numReaders);
        checkState(
                owner >= 0 && owner < numReaders,
                "Invalid split owner %s for partition %s with current parallelism %s",
                owner,
                partition,
                numReaders);
        splitOwners.put(partition, owner);
        return owner;
    }

    /** Returns the recorded owner of a partition, or -1 if it has none for this parallelism. */
    private int recordedSplitOwner(TopicPartition partition, int numReaders) {
        if (splitOwnersParallelism == numReaders) {
            final Integer owner = splitOwners.get(partition);
            if (owner != null) {
                return owner;
            }
        }
        // The hash strategy derives owners from the partition alone.
        return ownerAssigner.ownerOf(partition, numReaders);
    }

    private void resetSplitOwnersOnParallelismChange(int numReaders) {
        if (splitOwnersParallelism != numReaders) {
            splitOwners.clear();
            splitOwnersParallelism = numReaders;
        }
    }

    /**
     * Adds a split to the pending queue, replacing any pending copy of the same partition. The
     * owner index must match {@code numReaders}; see {@link #reindexPendingSplitsForParallelism}.
     */
    private void enqueuePendingSplit(KafkaPartitionSplit split, int numReaders) {
        enqueuePendingSplit(split, numReaders, -1);
    }

    /** Same as above, but uses {@code fixedOwner} instead of selecting one if it is not -1. */
    private void enqueuePendingSplit(KafkaPartitionSplit split, int numReaders, int fixedOwner) {
        final TopicPartition partition = split.getTopicPartition();
        if (pendingSplitsByPartition.containsKey(partition)) {
            removeFromOwnerIndex(partition, splitOwners.get(partition));
        }
        final int owner;
        if (fixedOwner < 0) {
            owner = selectSplitOwner(split, numReaders);
        } else {
            resetSplitOwnersOnParallelismChange(numReaders);
            splitOwners.put(partition, fixedOwner);
            owner = fixedOwner;
        }
        pendingSplitsByPartition.put(partition, split);
        pendingPartitionsByOwner.computeIfAbsent(owner, ignored -> new HashSet<>()).add(partition);
    }

    private void removeFromOwnerIndex(TopicPartition partition, @Nullable Integer owner) {
        if (owner == null) {
            pendingPartitionsByOwner.values().forEach(partitions -> partitions.remove(partition));
            return;
        }
        final Set<TopicPartition> partitions = pendingPartitionsByOwner.get(owner);
        if (partitions != null && partitions.remove(partition) && partitions.isEmpty()) {
            pendingPartitionsByOwner.remove(owner);
        }
    }

    private boolean hasPendingSplitsFor(int reader) {
        final Set<TopicPartition> partitions = pendingPartitionsByOwner.get(reader);
        return partitions != null && !partitions.isEmpty();
    }

    private void clearPendingSplits() {
        pendingSplitsByPartition.clear();
        pendingPartitionsByOwner.clear();
    }

    /**
     * Selects owners again for every pending split after the parallelism changed, in partition
     * order so the result is deterministic.
     */
    private void reindexPendingSplitsForParallelism(int numReaders) {
        if (splitOwnersParallelism == numReaders || pendingSplitsByPartition.isEmpty()) {
            return;
        }
        final List<KafkaPartitionSplit> splits = new ArrayList<>(pendingSplitsByPartition.values());
        splits.sort(Comparator.comparing(KafkaPartitionSplit::getTopicPartition, PARTITION_ORDER));
        clearPendingSplits();
        resetSplitOwnersOnParallelismChange(numReaders);
        for (KafkaPartitionSplit split : splits) {
            enqueuePendingSplit(split, numReaders);
        }
    }

    private boolean isKnownPartition(TopicPartition partition) {
        return assignedSplits.containsKey(partition)
                || pendingSplitsByPartition.containsKey(partition)
                || recoveryGate.isPendingSplit(partition);
    }

    /** Opens the recovery gate once all readers have registered and assigns pending splits. */
    private void openRecoveryGateIfReady() {
        openRecoveryGateIfReady(context.registeredReaders().keySet());
    }

    private void openRecoveryGateIfReady(Set<Integer> registeredReaders) {
        if (registeredReaders.size() < context.currentParallelism()) {
            LOG.debug(
                    "Waiting for the remaining readers to register before reassigning splits for"
                            + " consumer group {} ({} of {} readers registered).",
                    consumerGroupId,
                    registeredReaders.size(),
                    context.currentParallelism());
            return;
        }
        LOG.info(
                "All {} readers registered for consumer group {}, reassigning restored splits.",
                registeredReaders.size(),
                consumerGroupId);
        recoveryGate.open();
        // Splits collected while the gate was closed have no owner yet. Select one per partition
        // in a single batch.
        final Map<TopicPartition, KafkaPartitionSplit> splitsByPartition =
                mergePendingSplits(Collections.emptyList());
        clearPendingSplits();
        ownerAssigner.reset();
        splitOwners.clear();
        LOG.info(
                "Reassigning {} pending split(s) to {} readers with strategy {} for consumer"
                        + " group {}.",
                splitsByPartition.size(),
                registeredReaders.size(),
                ownerAssigner.strategyName(),
                consumerGroupId);
        addPartitionSplitChangeToPendingAssignments(splitsByPartition.values());
        assignPendingPartitionSplits(registeredReaders);
    }

    /**
     * Merges splits awaiting recovery reassignment, later sources winning: fallbackSplits,
     * pendingSplitsByPartition, reader reports, returned splits.
     */
    private Map<TopicPartition, KafkaPartitionSplit> mergePendingSplits(
            Collection<KafkaPartitionSplit> fallbackSplits) {
        final Map<TopicPartition, KafkaPartitionSplit> splitsByPartition = new LinkedHashMap<>();
        for (KafkaPartitionSplit split : fallbackSplits) {
            splitsByPartition.put(split.getTopicPartition(), split);
        }
        splitsByPartition.putAll(pendingSplitsByPartition);
        for (KafkaPartitionSplit split : recoveryGate.pendingReportedSplits()) {
            splitsByPartition.put(split.getTopicPartition(), split);
        }
        for (KafkaPartitionSplit split : recoveryGate.pendingReturnedSplits()) {
            // Returned splits carry a newer position than reader reports.
            splitsByPartition.put(split.getTopicPartition(), split);
        }
        return splitsByPartition;
    }

    @Override
    public void close() {
        if (adminClient != null) {
            adminClient.close();
        }
    }

    // ----------------- private methods -------------------

    /**
     * List subscribed topic partitions on Kafka brokers.
     *
     * <p>NOTE: This method should only be invoked in the worker executor thread, because it
     * requires network I/O with Kafka brokers.
     *
     * @return Set of subscribed {@link TopicPartition}s
     */
    private Set<TopicPartition> getSubscribedTopicPartitions() {
        return subscriber.getSubscribedTopicPartitions(adminClient);
    }

    /**
     * Check if there's any partition changes within subscribed topic partitions fetched by worker
     * thread, and invoke {@link KafkaSourceEnumerator#initializePartitionSplits(PartitionChange)}
     * in worker thread to initialize splits for new partitions.
     *
     * <p>NOTE: This method should only be invoked in the coordinator executor thread.
     *
     * @param fetchedPartitions Map from topic name to its description
     * @param t Exception in worker thread
     */
    private void checkPartitionChanges(Set<TopicPartition> fetchedPartitions, Throwable t) {
        if (t != null) {
            throw new FlinkRuntimeException(
                    "Failed to list subscribed topic partitions due to ", t);
        }

        final PartitionChange partitionChange =
                getPartitionChange(fetchedPartitions, !initialDiscoveryFinished);
        // A bounded source must reach finishPartitionDiscovery even when nothing changed, as
        // that is where its readers are signaled. After a restore every subscribed partition is
        // already assigned, so the change is empty.
        if (partitionChange.isEmpty()) {
            if (boundedness == Boundedness.BOUNDED && partitionDiscoveryIntervalMs <= 0) {
                finishPartitionDiscovery();
            }
            return;
        }
        context.callAsync(
                () -> initializePartitionSplits(partitionChange),
                this::handlePartitionSplitChanges);
    }

    private void finishPartitionDiscovery() {
        initialDiscoveryFinished = true;
        noMoreNewPartitionSplits = partitionDiscoveryIntervalMs <= 0;
        if (partitionDiscoveryIntervalMs <= 0) {
            LOG.debug("Partition discovery is disabled.");
        }
        assignPendingPartitionSplits(context.registeredReaders().keySet());
    }

    /**
     * Initialize splits for newly discovered partitions.
     *
     * <p>Enumerator will be responsible for fetching offsets when initializing splits if:
     *
     * <ul>
     *   <li>using timestamp for initializing offset
     *   <li>or using specified offset, but the offset is not provided for the newly discovered
     *       partitions
     * </ul>
     *
     * <p>Otherwise offsets will be initialized by readers.
     *
     * <p>NOTE: This method should only be invoked in the worker executor thread, because it
     * potentially requires network I/O with Kafka brokers for fetching offsets.
     *
     * @param partitionChange Newly discovered and removed partitions
     * @return {@link KafkaPartitionSplit} of new partitions and {@link TopicPartition} of removed
     *     partitions
     */
    private PartitionSplitChange initializePartitionSplits(PartitionChange partitionChange) {
        Set<TopicPartition> newPartitions = partitionChange.getNewPartitions();
        Set<TopicPartition> initialPartitions = partitionChange.getInitialPartitions();

        // initial partitions use OffsetsInitializer specified by the user while new partitions use
        // EARLIEST
        Map<TopicPartition, Long> startingOffsets =
                newLinkedHashMapWithExpectedSize(newPartitions.size() + initialPartitions.size());
        Map<TopicPartition, Long> stoppingOffsets =
                newLinkedHashMapWithExpectedSize(newPartitions.size() + initialPartitions.size());
        if (!newPartitions.isEmpty()) {
            initOffsets(
                    newPartitions,
                    newDiscoveryOffsetsInitializer,
                    startingOffsets,
                    stoppingOffsets);
        }
        if (!initialPartitions.isEmpty()) {
            initOffsets(
                    initialPartitions, startingOffsetInitializer, startingOffsets, stoppingOffsets);
        }

        Set<KafkaPartitionSplit> partitionSplits =
                new HashSet<>(newPartitions.size() + initialPartitions.size());
        for (Entry<TopicPartition, Long> tpAndStartingOffset : startingOffsets.entrySet()) {
            TopicPartition tp = tpAndStartingOffset.getKey();
            long startingOffset = tpAndStartingOffset.getValue();
            long stoppingOffset =
                    stoppingOffsets.getOrDefault(tp, KafkaPartitionSplit.NO_STOPPING_OFFSET);
            partitionSplits.add(new KafkaPartitionSplit(tp, startingOffset, stoppingOffset));
        }
        return new PartitionSplitChange(partitionSplits, partitionChange.getRemovedPartitions());
    }

    private void initOffsets(
            Set<TopicPartition> partitions,
            OffsetsInitializer startOffsetInitializer,
            Map<TopicPartition, Long> startingOffsets,
            Map<TopicPartition, Long> stoppingOffsets) {
        OffsetsInitializer.PartitionOffsetsRetriever offsetsRetriever = getOffsetsRetriever();
        startingOffsets.putAll(
                startOffsetInitializer.getPartitionOffsets(partitions, offsetsRetriever));
        stoppingOffsets.putAll(
                stoppingOffsetInitializer.getPartitionOffsets(partitions, offsetsRetriever));
    }

    /**
     * Mark partition splits initialized by {@link
     * KafkaSourceEnumerator#initializePartitionSplits(PartitionChange)} as pending and try to
     * assign pending splits to registered readers.
     *
     * <p>NOTE: This method should only be invoked in the coordinator executor thread.
     *
     * @param partitionSplitChange Partition split changes
     * @param t Exception in worker thread
     */
    private void handlePartitionSplitChanges(
            PartitionSplitChange partitionSplitChange, Throwable t) {
        if (t != null) {
            throw new FlinkRuntimeException("Failed to initialize partition splits due to ", t);
        }
        List<KafkaPartitionSplit> newPartitionSplits = new ArrayList<>();
        final Set<TopicPartition> knownPartitions = getKnownPartitions();
        for (KafkaPartitionSplit split : partitionSplitChange.newPartitionSplits) {
            final TopicPartition partition = split.getTopicPartition();
            // Skip known partitions: reported offsets take precedence, and overlapping discovery
            // callbacks must not assign the same partition twice.
            if (!knownPartitions.add(partition)) {
                LOG.debug("Ignoring stale initialization for known partition {}", partition);
                continue;
            }
            unassignedSplits.put(partition, split);
            newPartitionSplits.add(split);
        }
        LOG.info("Partition split changes: {}", partitionSplitChange);
        // TODO: Handle removed partitions.
        addPartitionSplitChangeToPendingAssignments(newPartitionSplits);
        finishPartitionDiscovery();
    }

    // This method should only be invoked in the coordinator executor thread.
    private void addPartitionSplitChangeToPendingAssignments(
            Collection<KafkaPartitionSplit> newPartitionSplits) {
        if (newPartitionSplits.isEmpty()) {
            return;
        }
        if (!recoveryGate.isOpen()) {
            // Owners are selected once when the gate opens. Until then keep the latest split per
            // physical partition.
            newPartitionSplits.forEach(
                    split -> pendingSplitsByPartition.put(split.getTopicPartition(), split));
            return;
        }
        final int numReaders = context.currentParallelism();
        // Split equality includes offsets. If a batch repeats a partition, its last supplied
        // position wins.
        final Map<TopicPartition, KafkaPartitionSplit> splitsByPartition = new LinkedHashMap<>();
        newPartitionSplits.forEach(
                split -> splitsByPartition.put(split.getTopicPartition(), split));
        List<KafkaPartitionSplit> sortedSplits = new ArrayList<>(splitsByPartition.values());
        if (ownerAssigner.requiresPartitionOrder()) {
            sortedSplits.sort(
                    Comparator.comparing(KafkaPartitionSplit::getTopicPartition, PARTITION_ORDER));
        }
        reindexPendingSplitsForParallelism(numReaders);
        for (KafkaPartitionSplit split : sortedSplits) {
            // Keep one pending copy per physical partition.
            enqueuePendingSplit(split, numReaders);
        }
        LOG.debug(
                "Added {} to pending assignments for {} readers of consumer group {}.",
                sortedSplits,
                numReaders,
                consumerGroupId);
    }

    // This method should only be invoked in the coordinator executor thread.
    private void assignPendingPartitionSplits(Set<Integer> pendingReaders) {
        if (!recoveryGate.isOpen()) {
            // Hold assignments until all readers have registered.
            return;
        }
        Map<Integer, List<KafkaPartitionSplit>> incrementalAssignment = new HashMap<>();
        // Owners are chosen when splits become pending. They only need to be chosen again after
        // the parallelism changed.
        reindexPendingSplitsForParallelism(context.currentParallelism());
        for (int reader : pendingReaders) {
            final Set<TopicPartition> partitions = pendingPartitionsByOwner.remove(reader);
            if (partitions == null || partitions.isEmpty()) {
                continue;
            }
            final List<TopicPartition> sortedPartitions = new ArrayList<>(partitions);
            sortedPartitions.sort(PARTITION_ORDER);
            final List<KafkaPartitionSplit> splits = new ArrayList<>(sortedPartitions.size());
            for (TopicPartition partition : sortedPartitions) {
                final KafkaPartitionSplit split = pendingSplitsByPartition.remove(partition);
                splits.add(split);
                assignedSplits.put(partition, split);
                unassignedSplits.remove(partition);
                recoveryGate.removePendingSplit(partition);
            }
            incrementalAssignment.put(reader, splits);
        }

        // Assign pending splits to readers
        if (!incrementalAssignment.isEmpty()) {
            LOG.info(
                    "Assigning splits for consumer group {} with strategy {}, split count per"
                            + " reader: {}",
                    consumerGroupId,
                    ownerAssigner.strategyName(),
                    incrementalAssignment.entrySet().stream()
                            .collect(
                                    Collectors.toMap(
                                            Map.Entry::getKey, entry -> entry.getValue().size())));
            LOG.debug("Assigning splits to readers {}", incrementalAssignment);
            context.assignSplits(new SplitsAssignment<>(incrementalAssignment));
        }

        signalNoMoreSplitsIfDone();
    }

    /**
     * Signals NoMoreSplitsEvent to every registered reader with nothing left to receive. Checking
     * all readers covers readers skipped while other returned splits were still pending.
     */
    private void signalNoMoreSplitsIfDone() {
        if (noMoreNewPartitionSplits
                && boundedness == Boundedness.BOUNDED
                && !recoveryGate.hasPendingReportedSplits()
                && !recoveryGate.hasPendingReturnedSplits()) {
            for (int reader : context.registeredReaders().keySet()) {
                if (!hasPendingSplitsFor(reader) && readersWithNoMoreSplits.add(reader)) {
                    LOG.debug(
                            "No more KafkaPartitionSplits to assign. Sending NoMoreSplitsEvent to"
                                    + " reader {} in consumer group {}.",
                            reader,
                            consumerGroupId);
                    context.signalNoMoreSplits(reader);
                }
            }
        }
    }

    @VisibleForTesting
    PartitionChange getPartitionChange(
            Set<TopicPartition> fetchedPartitions, boolean initialDiscovery) {
        final Set<TopicPartition> removedPartitions = new HashSet<>();
        Set<TopicPartition> newPartitions = new HashSet<>(fetchedPartitions);
        Consumer<TopicPartition> dedupOrMarkAsRemoved =
                (tp) -> {
                    if (!newPartitions.remove(tp)) {
                        removedPartitions.add(tp);
                    }
                };

        getKnownPartitions().forEach(dedupOrMarkAsRemoved);

        if (!newPartitions.isEmpty()) {
            LOG.info("Discovered new partitions: {}", newPartitions);
        }
        if (!removedPartitions.isEmpty()) {
            LOG.info("Discovered removed partitions: {}", removedPartitions);
        }

        Set<TopicPartition> initialPartitions = new HashSet<>();
        if (initialDiscovery) {
            initialPartitions.addAll(newPartitions);
            newPartitions.clear();
        }
        // migration path, ensure that partitions without offset are properly initialized
        for (KafkaPartitionSplit split : unassignedSplits.values()) {
            if (split.isMigrated()) {
                initialPartitions.add(split.getTopicPartition());
            }
        }
        return new PartitionChange(initialPartitions, newPartitions, removedPartitions);
    }

    private Set<TopicPartition> getKnownPartitions() {
        Set<TopicPartition> knownPartitions = new HashSet<>(assignedSplits.keySet());
        knownPartitions.addAll(pendingSplitsByPartition.keySet());
        recoveryGate
                .pendingReportedSplits()
                .forEach(split -> knownPartitions.add(split.getTopicPartition()));
        recoveryGate
                .pendingReturnedSplits()
                .forEach(split -> knownPartitions.add(split.getTopicPartition()));

        return knownPartitions;
    }

    private AdminClient getKafkaAdminClient() {
        Properties adminClientProps = new Properties();
        deepCopyProperties(properties, adminClientProps);
        // set client id prefix
        String clientIdPrefix =
                adminClientProps.getProperty(KafkaSourceOptions.CLIENT_ID_PREFIX.key());
        adminClientProps.setProperty(
                ConsumerConfig.CLIENT_ID_CONFIG, clientIdPrefix + "-enumerator-admin-client");
        return AdminClient.create(adminClientProps);
    }

    private OffsetsInitializer.PartitionOffsetsRetriever getOffsetsRetriever() {
        String groupId = properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
        return new PartitionOffsetsRetrieverImpl(adminClient, groupId);
    }

    Map<TopicPartition, KafkaPartitionSplit> getPendingSplitsByPartition() {
        return pendingSplitsByPartition;
    }

    /**
     * Returns the index of the target subtask that a specific Kafka partition should be assigned
     * to.
     *
     * <p>The resulting distribution of partitions of a single topic has the following contract:
     *
     * <ul>
     *   <li>1. Uniformly distributed across subtasks
     *   <li>2. Partitions are round-robin distributed (strictly clockwise w.r.t. ascending subtask
     *       indices) by using the partition id as the offset from a starting index (i.e., the index
     *       of the subtask which partition 0 of the topic will be assigned to, determined using the
     *       topic name).
     * </ul>
     *
     * @param tp the Kafka partition to assign.
     * @param numReaders the total number of readers.
     * @return the id of the subtask that owns the split.
     */
    public static int getSplitOwner(TopicPartition tp, int numReaders) {
        int startIndex = ((tp.topic().hashCode() * 31) & 0x7FFFFFFF) % numReaders;

        // here, the assumption is that the id of Kafka partitions are always ascending
        // starting from 0, and therefore can be used directly as the offset clockwise from the
        // start index
        return (startIndex + tp.partition()) % numReaders;
    }

    @VisibleForTesting
    static void deepCopyProperties(Properties from, Properties to) {
        for (String key : from.stringPropertyNames()) {
            to.setProperty(key, from.getProperty(key));
        }
    }

    // --------------- private class ---------------

    /** A container class to hold the newly added partitions and removed partitions. */
    @VisibleForTesting
    static class PartitionChange {
        private final Set<TopicPartition> initialPartitions;
        private final Set<TopicPartition> newPartitions;
        private final Set<TopicPartition> removedPartitions;

        PartitionChange(
                Set<TopicPartition> initialPartitions,
                Set<TopicPartition> newPartitions,
                Set<TopicPartition> removedPartitions) {
            this.initialPartitions = initialPartitions;
            this.newPartitions = newPartitions;
            this.removedPartitions = removedPartitions;
        }

        public Set<TopicPartition> getInitialPartitions() {
            return initialPartitions;
        }

        public Set<TopicPartition> getNewPartitions() {
            return newPartitions;
        }

        public Set<TopicPartition> getRemovedPartitions() {
            return removedPartitions;
        }

        public boolean isEmpty() {
            return initialPartitions.isEmpty()
                    && newPartitions.isEmpty()
                    && removedPartitions.isEmpty();
        }
    }

    private static class PartitionSplitChange {
        private final Set<KafkaPartitionSplit> newPartitionSplits;
        private final Set<TopicPartition> removedPartitions;

        private PartitionSplitChange(
                Set<KafkaPartitionSplit> newPartitionSplits,
                Set<TopicPartition> removedPartitions) {
            this.newPartitionSplits = Collections.unmodifiableSet(newPartitionSplits);
            this.removedPartitions = Collections.unmodifiableSet(removedPartitions);
        }

        @Override
        public String toString() {
            return "PartitionSplitChange{"
                    + "newPartitionSplits="
                    + newPartitionSplits
                    + ", removedPartitions="
                    + removedPartitions
                    + '}';
        }
    }

    /** The implementation for offsets retriever with a consumer and an admin client. */
    @VisibleForTesting
    public static class PartitionOffsetsRetrieverImpl
            implements OffsetsInitializer.PartitionOffsetsRetriever {
        private final AdminClient adminClient;
        private final String groupId;

        public PartitionOffsetsRetrieverImpl(AdminClient adminClient, String groupId) {
            this.adminClient = checkNotNull(adminClient);
            this.groupId = groupId;
        }

        @Override
        public Map<TopicPartition, Long> committedOffsets(Collection<TopicPartition> partitions) {
            ListConsumerGroupOffsetsSpec offsetsSpec =
                    new ListConsumerGroupOffsetsSpec().topicPartitions(partitions);
            try {
                return adminClient
                        .listConsumerGroupOffsets(Collections.singletonMap(groupId, offsetsSpec))
                        .partitionsToOffsetAndMetadata()
                        .thenApply(
                                result -> {
                                    Map<TopicPartition, Long> offsets = new HashMap<>();
                                    result.forEach(
                                            (tp, oam) -> {
                                                if (oam != null) {
                                                    offsets.put(tp, oam.offset());
                                                }
                                            });
                                    return offsets;
                                })
                        .get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new FlinkRuntimeException(
                        "Interrupted while listing offsets for consumer group " + groupId, e);
            } catch (ExecutionException e) {
                throw new FlinkRuntimeException(
                        "Failed to fetch committed offsets for consumer group "
                                + groupId
                                + " due to",
                        e);
            }
        }

        /**
         * List offsets for the specified partitions and OffsetSpec. This operation enables to find
         * the beginning offset, end offset as well as the offset matching a timestamp in
         * partitions.
         *
         * @param topicPartitionOffsets The mapping from partition to the OffsetSpec to look up.
         * @return The list offsets result.
         * @see KafkaAdminClient#listOffsets(Map)
         */
        private Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> listOffsets(
                Map<TopicPartition, OffsetSpec> topicPartitionOffsets) {
            try {
                return adminClient
                        .listOffsets(topicPartitionOffsets)
                        .all()
                        .thenApply(
                                result -> {
                                    Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo>
                                            offsets = new HashMap<>();
                                    result.forEach(
                                            (tp, listOffsetsResultInfo) -> {
                                                if (listOffsetsResultInfo != null) {
                                                    offsets.put(tp, listOffsetsResultInfo);
                                                }
                                            });
                                    return offsets;
                                })
                        .get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new FlinkRuntimeException(
                        "Interrupted while listing offsets for topic partitions: "
                                + topicPartitionOffsets,
                        e);
            } catch (ExecutionException e) {
                throw new FlinkRuntimeException(
                        "Failed to list offsets for topic partitions: "
                                + topicPartitionOffsets
                                + " due to",
                        e);
            }
        }

        private Map<TopicPartition, Long> listOffsets(
                Collection<TopicPartition> partitions, OffsetSpec offsetSpec) {
            return listOffsets(
                            partitions.stream()
                                    .collect(
                                            Collectors.toMap(
                                                    partition -> partition, __ -> offsetSpec)))
                    .entrySet()
                    .stream()
                    .collect(
                            Collectors.toMap(
                                    Map.Entry::getKey, entry -> entry.getValue().offset()));
        }

        @Override
        public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions) {
            return listOffsets(partitions, OffsetSpec.latest());
        }

        @Override
        public Map<TopicPartition, Long> beginningOffsets(Collection<TopicPartition> partitions) {
            return listOffsets(partitions, OffsetSpec.earliest());
        }

        @Override
        public Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(
                Map<TopicPartition, Long> timestampsToSearch) {
            return listOffsets(
                            timestampsToSearch.entrySet().stream()
                                    .collect(
                                            Collectors.toMap(
                                                    Map.Entry::getKey,
                                                    entry ->
                                                            OffsetSpec.forTimestamp(
                                                                    entry.getValue()))))
                    .entrySet()
                    .stream()
                    // OffsetAndTimestamp cannot be initialized with a negative offset, which is
                    // possible if the timestamp does not correspond to an offset and the topic
                    // partition is empty
                    .filter(entry -> entry.getValue().offset() >= 0)
                    .collect(
                            Collectors.toMap(
                                    Map.Entry::getKey,
                                    entry ->
                                            new OffsetAndTimestamp(
                                                    entry.getValue().offset(),
                                                    entry.getValue().timestamp(),
                                                    entry.getValue().leaderEpoch())));
        }
    }

    @VisibleForTesting
    boolean topicIntegrityCheckEnabled() {
        return topicIntegrityCheckEnabled;
    }
}
