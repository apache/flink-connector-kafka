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

package org.apache.flink.connector.kafka.sink.internal;

import org.apache.flink.annotation.Internal;
import org.apache.flink.connector.kafka.sink.internal.TransactionAbortStrategyImpl.TransactionAborter;
import org.apache.flink.connector.kafka.util.AdminUtils;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TransactionDescription;
import org.apache.kafka.clients.admin.TransactionListing;
import org.apache.kafka.clients.admin.TransactionState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.flink.connector.kafka.sink.internal.TransactionalIdFactory.extractSubtaskId;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** Implementation of {@link TransactionAbortStrategyImpl.Context}. */
@Internal
public class TransactionAbortStrategyContextImpl implements TransactionAbortStrategyImpl.Context {
    private static final Logger LOG =
            LoggerFactory.getLogger(TransactionAbortStrategyContextImpl.class);

    private final Supplier<Admin> adminSupplier;
    private final Supplier<Collection<String>> topicNames;
    private final int currentSubtaskId;
    private final int currentParallelism;
    private final Set<Integer> ownedSubtaskIds;
    private final int totalNumberOfOwnedSubtasks;
    private final Set<String> prefixesToAbort;
    private final long startCheckpointId;
    private final TransactionAborter transactionAborter;

    /**
     * Transactions that must not be aborted unless the broker reported a later one under the id.
     */
    private final Map<String, CheckpointTransaction> precommittedTransactions;

    /** Aborts the broker-side transaction of a superseded precommitted transactional id. */
    private final Consumer<String> precommittedTransactionAborter;

    /** Describes transactional ids on the broker; ids the broker does not know are absent. */
    private final Function<Collection<String>, Map<String, TransactionDescription>>
            transactionDescriber;

    /** Creates a new {@link TransactionAbortStrategyContextImpl}. */
    public TransactionAbortStrategyContextImpl(
            Supplier<Collection<String>> topicNames,
            int currentSubtaskId,
            int currentParallelism,
            int[] ownedSubtaskIds,
            int totalNumberOfOwnedSubtasks,
            List<String> prefixesToAbort,
            long startCheckpointId,
            TransactionAborter transactionAborter,
            Supplier<Admin> adminSupplier,
            Collection<CheckpointTransaction> precommittedTransactions,
            Consumer<String> precommittedTransactionAborter) {
        this(
                topicNames,
                currentSubtaskId,
                currentParallelism,
                ownedSubtaskIds,
                totalNumberOfOwnedSubtasks,
                prefixesToAbort,
                startCheckpointId,
                transactionAborter,
                adminSupplier,
                precommittedTransactions,
                precommittedTransactionAborter,
                transactionalIds ->
                        AdminUtils.describeTransactions(adminSupplier.get(), transactionalIds));
    }

    /** Creates a context that describes transactional ids through the given function; for tests. */
    TransactionAbortStrategyContextImpl(
            Supplier<Collection<String>> topicNames,
            int currentSubtaskId,
            int currentParallelism,
            int[] ownedSubtaskIds,
            int totalNumberOfOwnedSubtasks,
            List<String> prefixesToAbort,
            long startCheckpointId,
            TransactionAborter transactionAborter,
            Supplier<Admin> adminSupplier,
            Collection<CheckpointTransaction> precommittedTransactions,
            Consumer<String> precommittedTransactionAborter,
            Function<Collection<String>, Map<String, TransactionDescription>>
                    transactionDescriber) {
        this.topicNames = checkNotNull(topicNames, "topicNames must not be null");
        this.currentSubtaskId = currentSubtaskId;
        this.currentParallelism = currentParallelism;
        this.ownedSubtaskIds = Arrays.stream(ownedSubtaskIds).boxed().collect(Collectors.toSet());
        this.totalNumberOfOwnedSubtasks = totalNumberOfOwnedSubtasks;
        this.prefixesToAbort = Set.copyOf(prefixesToAbort);
        this.startCheckpointId = startCheckpointId;
        this.transactionAborter =
                checkNotNull(transactionAborter, "transactionAborter must not be null");
        this.adminSupplier = checkNotNull(adminSupplier, "adminSupplier must not be null");
        checkNotNull(precommittedTransactions, "precommittedTransactions must not be null");
        this.precommittedTransactions = new HashMap<>();
        for (CheckpointTransaction transaction : precommittedTransactions) {
            this.precommittedTransactions.put(transaction.getTransactionalId(), transaction);
        }
        this.precommittedTransactionAborter =
                checkNotNull(
                        precommittedTransactionAborter,
                        "precommittedTransactionAborter must not be null");
        this.transactionDescriber =
                checkNotNull(transactionDescriber, "transactionDescriber must not be null");
    }

    @Override
    public Collection<String> getOpenTransactionsForTopics() {
        return AdminUtils.getOpenTransactionsForTopics(adminSupplier.get(), topicNames.get())
                .stream()
                .map(TransactionListing::transactionalId)
                .collect(Collectors.toList());
    }

    @Override
    public boolean ownsTransactionalId(String transactionalId) {
        // Only the subtask that owns a respective state with oldSubtaskId can abort it
        // For upscaling: use the modulo operator to extrapolate ownership
        return ownedSubtaskIds.contains(
                extractSubtaskId(transactionalId) % totalNumberOfOwnedSubtasks);
    }

    @Override
    public int getCurrentSubtaskId() {
        return currentSubtaskId;
    }

    @Override
    public int getCurrentParallelism() {
        return currentParallelism;
    }

    @Override
    public Set<String> getPrefixesToAbort() {
        return prefixesToAbort;
    }

    @Override
    public Set<String> getPrecommittedTransactionalIds() {
        return Collections.unmodifiableSet(precommittedTransactions.keySet());
    }

    @Override
    public Set<String> getSupersededPrecommittedTransactionalIds(
            Collection<String> openTransactionalIds) {
        // Describe only what the decision needs: ids that the listing reported as open and whose
        // state recorded the producer id and epoch. State written before v3 did not record them
        // and keeps the old behavior. Describing the other precommitted ids could fail recovery
        // for a transaction that needs no abort, for example when the describe permission on an
        // already completed id is gone.
        List<String> candidates = new ArrayList<>();
        for (String transactionalId : openTransactionalIds) {
            CheckpointTransaction transaction = precommittedTransactions.get(transactionalId);
            if (transaction != null && transaction.hasKnownProducerIdAndEpoch()) {
                candidates.add(transactionalId);
            }
        }
        if (candidates.isEmpty()) {
            return Collections.emptySet();
        }
        // one batched describe call
        Map<String, TransactionDescription> descriptions = transactionDescriber.apply(candidates);
        Set<String> supersededTransactionalIds = new HashSet<>();
        for (String transactionalId : candidates) {
            // the broker does not know an id without a description any more; nothing to abort
            TransactionDescription description = descriptions.get(transactionalId);
            if (description != null
                    && isSuperseded(precommittedTransactions.get(transactionalId), description)) {
                supersededTransactionalIds.add(transactionalId);
            }
        }
        return supersededTransactionalIds;
    }

    private static boolean isSuperseded(
            CheckpointTransaction transaction, TransactionDescription description) {
        // The listing that selected this id is an earlier request; a transaction that completed
        // since then pins nothing and needs no abort.
        boolean superseded =
                description.state() == TransactionState.ONGOING
                        && (description.producerId() != transaction.getProducerId()
                                || description.producerEpoch() > transaction.getEpoch());
        if (superseded) {
            LOG.warn(
                    "Restored transaction {} recorded producer id {} and epoch {}, but the broker"
                            + " reported producer id {} and epoch {} in state {}; the id was reused"
                            + " after the checkpoint, so the committer cannot commit the restored"
                            + " transaction, and the reported transaction is aborted.",
                    transaction.getTransactionalId(),
                    transaction.getProducerId(),
                    transaction.getEpoch(),
                    description.producerId(),
                    description.producerEpoch(),
                    description.state());
        }
        return superseded;
    }

    @Override
    public void abortSupersededPrecommittedTransaction(String transactionalId) {
        precommittedTransactionAborter.accept(transactionalId);
    }

    @Override
    public long getStartCheckpointId() {
        return startCheckpointId;
    }

    public TransactionAborter getTransactionAborter() {
        return transactionAborter;
    }
}
