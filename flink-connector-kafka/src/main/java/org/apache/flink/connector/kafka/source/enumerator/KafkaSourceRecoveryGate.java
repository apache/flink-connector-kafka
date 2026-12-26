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
 * Tracks splits awaiting recovery reassignment and whether the {@link KafkaSourceEnumerator} may
 * assign. Closed on restore until all readers register. Disabled for dynamic source
 * sub-enumerators.
 *
 * <p>Accessed only from the coordinator executor thread.
 */
@Internal
final class KafkaSourceRecoveryGate {

    /** Splits reported by readers on registration that have not been assigned yet. */
    private final Map<TopicPartition, KafkaPartitionSplit> pendingReportedSplits;

    /** Splits returned by readers that supersede older checkpoint reports until reassignment. */
    private final Map<TopicPartition, KafkaPartitionSplit> pendingReturnedSplits;

    /** Whether recovery reassignment is enabled for this enumerator. */
    private final boolean reassignmentEnabled;

    /** Whether splits may be assigned to readers. */
    private boolean opened;

    static KafkaSourceRecoveryGate forSource(KafkaSourceEnumState state) {
        // A restored state may contain only unassigned splits.
        return new KafkaSourceRecoveryGate(!state.splits().isEmpty(), true);
    }

    static KafkaSourceRecoveryGate managedByParent() {
        return new KafkaSourceRecoveryGate(false, false);
    }

    private KafkaSourceRecoveryGate(boolean restored, boolean reassignmentEnabled) {
        this.reassignmentEnabled = reassignmentEnabled;
        this.pendingReportedSplits = new HashMap<>();
        this.pendingReturnedSplits = new HashMap<>();
        // Fresh start or disabled: assign right away. Restore: hold until all readers register.
        this.opened = !reassignmentEnabled || !restored;
    }

    boolean isReassignmentEnabled() {
        return reassignmentEnabled;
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
        return Collections.unmodifiableCollection(pendingReportedSplits.values());
    }

    Collection<KafkaPartitionSplit> pendingReturnedSplits() {
        return Collections.unmodifiableCollection(pendingReturnedSplits.values());
    }

    /** Records reported splits (latest per partition) and returns them deduplicated. */
    List<KafkaPartitionSplit> recordReportedSplits(List<KafkaPartitionSplit> reportedSplits) {
        if (reportedSplits.isEmpty()) {
            return Collections.emptyList();
        }
        final Map<TopicPartition, KafkaPartitionSplit> reportedSplitsByPartition = new HashMap<>();
        for (KafkaPartitionSplit split : reportedSplits) {
            // A split returned after the checkpoint has a newer position and must win over a
            // subsequent registration report carrying the older checkpoint position.
            if (!pendingReturnedSplits.containsKey(split.getTopicPartition())) {
                reportedSplitsByPartition.put(split.getTopicPartition(), split);
            }
        }
        pendingReportedSplits.putAll(reportedSplitsByPartition);
        return new ArrayList<>(reportedSplitsByPartition.values());
    }

    /** Records returned splits and makes them take precedence over pending checkpoint reports. */
    void recordReturnedSplits(List<KafkaPartitionSplit> returnedSplits) {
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

    void removePendingSplit(TopicPartition partition) {
        pendingReportedSplits.remove(partition);
        pendingReturnedSplits.remove(partition);
    }
}
