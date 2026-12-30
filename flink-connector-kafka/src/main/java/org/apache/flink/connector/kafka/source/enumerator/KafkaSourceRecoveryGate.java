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
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;

import org.apache.kafka.common.TopicPartition;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Tracks splits awaiting recovery reassignment and controls whether the {@link
 * KafkaSourceEnumerator} may assign splits. When the restored state contains splits, the gate stays
 * closed until all readers register. Disabled for dynamic source sub-enumerators.
 *
 * <p>Not thread-safe; accessed only from the coordinator executor thread.
 */
@Internal
final class KafkaSourceRecoveryGate {

    /**
     * Restored splits reported by readers during registration and the reporting readers, indexed by
     * partition.
     */
    private final Map<TopicPartition, ReportedSplit> pendingReportedSplits;

    /** Splits returned by readers, indexed by partition. Takes precedence over reported splits. */
    private final Map<TopicPartition, KafkaPartitionSplit> pendingReturnedSplits;

    /** Whether recovery reassignment is enabled for this enumerator. */
    private final boolean reassignmentEnabled;

    /** Whether splits may be assigned to readers. */
    private boolean opened;

    static KafkaSourceRecoveryGate forSource(KafkaSourceEnumState state) {
        // A restored state may contain only unassigned splits, so check all splits.
        return new KafkaSourceRecoveryGate(!state.splits().isEmpty(), true);
    }

    static KafkaSourceRecoveryGate managedByParent() {
        return new KafkaSourceRecoveryGate(false, false);
    }

    private KafkaSourceRecoveryGate(boolean hasRestoredSplits, boolean reassignmentEnabled) {
        this.reassignmentEnabled = reassignmentEnabled;
        this.pendingReportedSplits = new HashMap<>();
        this.pendingReturnedSplits = new HashMap<>();
        // Open immediately on a fresh start or when reassignment is disabled; otherwise wait for
        // all readers to register.
        this.opened = !reassignmentEnabled || !hasRestoredSplits;
    }

    /**
     * Returns whether the enumerator collects reported splits on reader registration. This is false
     * for sub-enumerators managed by a parent. An ordinary source still collects reports while the
     * gate is closed so that restored splits can be reassigned when the gate opens.
     */
    boolean handlesReaderReports() {
        return reassignmentEnabled;
    }

    /**
     * Returns whether reported and returned splits should be checked against their current owners.
     */
    boolean shouldCheckSplitOwnership() {
        return reassignmentEnabled && opened;
    }

    boolean isOpen() {
        return opened;
    }

    void open() {
        this.opened = true;
    }

    boolean hasPendingReportedSplits() {
        return !pendingReportedSplits.isEmpty();
    }

    boolean hasPendingReturnedSplits() {
        return !pendingReturnedSplits.isEmpty();
    }

    Collection<KafkaPartitionSplit> pendingReportedSplits() {
        final List<KafkaPartitionSplit> splits = new ArrayList<>(pendingReportedSplits.size());
        for (ReportedSplit reportedSplit : pendingReportedSplits.values()) {
            splits.add(reportedSplit.split);
        }
        return Collections.unmodifiableList(splits);
    }

    Collection<KafkaPartitionSplit> pendingReturnedSplits() {
        return Collections.unmodifiableCollection(pendingReturnedSplits.values());
    }

    /**
     * Records the splits reported by a reader for partitions without returned splits and returns
     * the recorded splits. Returns an empty list when reassignment is disabled.
     *
     * <p>A reader that registers again, for example after failing before the gate opens, replaces
     * its earlier report of the same partition. While the gate is closed, a partition reported by
     * two different readers fails the enumerator, like in {@code DynamicKafkaSourceEnumerator}:
     * each restored split belongs to the state of exactly one reader, so the reader states are
     * inconsistent and neither starting offset can be chosen safely. The check runs on report
     * rather than when the gate opens because the enumerator state keeps one split per partition,
     * so a checkpoint taken in between would drop the duplicate. Once the gate is open, {@link
     * KafkaSourceEnumerator} drops reports from readers that do not own the partition before they
     * reach this method.
     *
     * @throws IllegalStateException if, while the gate is closed, another reader has already
     *     reported a split of the same partition
     */
    List<KafkaPartitionSplit> recordReportedSplits(
            int readerId, List<KafkaPartitionSplit> reportedSplits) {
        if (!reassignmentEnabled || reportedSplits.isEmpty()) {
            return Collections.emptyList();
        }
        final Map<TopicPartition, KafkaPartitionSplit> reportedSplitsByPartition = new HashMap<>();
        for (KafkaPartitionSplit split : reportedSplits) {
            final TopicPartition partition = split.getTopicPartition();
            // A split returned via addSplitsBack takes precedence over a registration report for
            // the same partition until reassignment.
            if (pendingReturnedSplits.containsKey(partition)) {
                continue;
            }
            final ReportedSplit previous = pendingReportedSplits.get(partition);
            if (!opened && previous != null && previous.readerId != readerId) {
                throw new IllegalStateException(
                        String.format(
                                "Split %s was reported by both reader %d and reader %d",
                                split, previous.readerId, readerId));
            }
            reportedSplitsByPartition.put(partition, split);
        }
        // Record the report only after all splits are checked.
        reportedSplitsByPartition.forEach(
                (partition, split) ->
                        pendingReportedSplits.put(partition, new ReportedSplit(split, readerId)));
        return new ArrayList<>(reportedSplitsByPartition.values());
    }

    /**
     * Records returned splits and removes any reported split for the same partition. Returned
     * splits take precedence over reported splits until reassignment. Has no effect when
     * reassignment is disabled.
     */
    void recordReturnedSplits(List<KafkaPartitionSplit> returnedSplits) {
        if (!reassignmentEnabled) {
            return;
        }
        for (KafkaPartitionSplit split : returnedSplits) {
            final TopicPartition partition = split.getTopicPartition();
            pendingReportedSplits.remove(partition);
            pendingReturnedSplits.put(partition, split);
        }
    }

    /** Returns whether a reported or returned split of the partition awaits reassignment. */
    boolean isPendingSplit(TopicPartition partition) {
        return pendingReportedSplits.containsKey(partition)
                || pendingReturnedSplits.containsKey(partition);
    }

    /** Removes the reported and returned split of a partition after it has been assigned. */
    void removePendingSplit(TopicPartition partition) {
        pendingReportedSplits.remove(partition);
        pendingReturnedSplits.remove(partition);
    }

    /** A restored split reported on registration and the reader that reported it. */
    private static final class ReportedSplit {
        private final KafkaPartitionSplit split;
        private final int readerId;

        private ReportedSplit(KafkaPartitionSplit split, int readerId) {
            this.split = split;
            this.readerId = readerId;
        }
    }
}
