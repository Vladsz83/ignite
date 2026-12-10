/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.compatibility.ru;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import org.jetbrains.annotations.Nullable;

/** Runs RU/RD workloads and accounts for successful operations on observed topologies. */
public final class RollingUpgradeWorkloadRunner implements AutoCloseable {
    /** Topology source. */
    private final TopologyProvider topologyProvider;

    /** Periodic workloads. */
    private final ScheduledExecutorService periodicExecutor;

    /** Continuous workloads. */
    private final ExecutorService continuousExecutor;

    /** Workload tasks by descriptor. */
    private final Map<WorkloadDescriptor, WorkloadTask> tasks = new ConcurrentHashMap<>();

    /** Successful executions by workload and topology. */
    private final Map<CoverageKey, LongAdder> successes = new ConcurrentHashMap<>();

    /** Once-per-composition operations already executed. */
    private final Set<CoverageKey> onceExecuted = ConcurrentHashMap.newKeySet();

    /** Worker failures. */
    private final ConcurrentLinkedQueue<WorkloadFailure> failures = new ConcurrentLinkedQueue<>();

    /** Closing flag. */
    private final AtomicBoolean closing = new AtomicBoolean();

    /** State shared by pause/resume and in-flight operation tracking. */
    private final Object stateMux = new Object();

    /** Whether new API calls are paused before a planned cluster-state transition. */
    private boolean paused;

    /** Currently executing user API calls. */
    private int activeOperations;

    /**
     * @param topologyProvider Topology provider.
     * @param threadPrefix Prefix for workload thread names.
     * @param threadCount Number of periodic and continuous worker threads.
     */
    public RollingUpgradeWorkloadRunner(TopologyProvider topologyProvider, String threadPrefix, int threadCount) {
        this.topologyProvider = Objects.requireNonNull(topologyProvider, "topologyProvider");

        if (threadPrefix == null || threadPrefix.isBlank() || threadCount <= 0)
            throw new IllegalArgumentException("A thread prefix and positive thread count are required");

        periodicExecutor = Executors.newScheduledThreadPool(
            threadCount,
            runnable -> workloadThread(runnable, threadPrefix + "-periodic")
        );
        continuousExecutor = Executors.newFixedThreadPool(
            threadCount,
            runnable -> workloadThread(runnable, threadPrefix + "-continuous")
        );
    }

    /** Start a periodic operation. The first attempt begins immediately; later attempts do not overlap. */
    public void startPeriodic(WorkloadDescriptor descriptor, Duration interval, WorkloadOperation operation) {
        requireRunning();
        Objects.requireNonNull(interval, "interval");
        Objects.requireNonNull(operation, "operation");

        long intervalMs = interval.toMillis();

        if (intervalMs <= 0)
            throw new IllegalArgumentException("Periodic interval must be at least one millisecond");

        WorkloadTask task = register(descriptor);

        try {
            ScheduledFuture<?> scheduled = periodicExecutor.scheduleWithFixedDelay(
                () -> {
                    if (closing.get() || task.stopped.get())
                        return;

                    try {
                        throwIfFailed();

                        executeOperation(descriptor, operation, null);
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();

                        if (!closing.get() && !task.stopped.get())
                            fail(task, e);
                    }
                    catch (Throwable e) {
                        if (!closing.get() && !task.stopped.get())
                            fail(task, e);
                    }
                },
                0,
                intervalMs,
                TimeUnit.MILLISECONDS
            );

            task.scheduled = scheduled;

            if (task.stopped.get())
                scheduled.cancel(true);

            task.started.countDown();
        }
        catch (RuntimeException e) {
            tasks.remove(descriptor, task);

            throw e;
        }
    }

    /**
     * Start a long-lived operation such as an event listener or continuous query. The operation must return only
     * after it has been cancelled by {@link #close()} or after an error. Call {@link WorkloadContext#markStarted()}
     * after listener registration, and {@link WorkloadContext#execute(WorkloadOperation)} for callback API calls.
     */
    public void startContinuous(WorkloadDescriptor descriptor, ContinuousWorkload workload) {
        requireRunning();
        Objects.requireNonNull(workload, "workload");

        WorkloadTask task = register(descriptor);

        try {
            Future<?> continuous = continuousExecutor.submit(
                () -> {
                    try {
                        workload.run(new WorkloadContext(descriptor, null), task.stopLatch);

                        if (!closing.get() && !task.stopped.get())
                            fail(task, new IllegalStateException("Continuous workload returned before shutdown"));
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();

                        if (!closing.get() && !task.stopped.get())
                            fail(task, e);
                    }
                    catch (Throwable e) {
                        if (!closing.get() && !task.stopped.get())
                            fail(task, e);
                    }
                }
            );

            task.continuous = continuous;

            if (task.stopped.get())
                continuous.cancel(true);
        }
        catch (RuntimeException e) {
            tasks.remove(descriptor, task);

            throw e;
        }
    }

    /**
     * Execute an operation once for the specified cluster composition. Duplicate requests for a descriptor and
     * composition are ignored after a successful execution.
     *
     * @return {@code true} if the operation ran, {@code false} if it already ran for that composition.
     */
    public boolean runOncePerComposition(
        WorkloadDescriptor descriptor,
        TopologySnapshot composition,
        WorkloadOperation operation
    ) throws Exception {
        requireRunning();
        throwIfFailed();
        Objects.requireNonNull(composition, "composition");
        Objects.requireNonNull(operation, "operation");

        CoverageKey key = new CoverageKey(descriptor, composition);

        if (!onceExecuted.add(key))
            return false;

        try {
            executeOperation(descriptor, operation, composition);

            return true;
        }
        catch (Throwable e) {
            onceExecuted.remove(key);
            recordFailure(descriptor, composition, e);

            if (e instanceof Exception)
                throw (Exception)e;

            if (e instanceof Error)
                throw (Error)e;

            throw new IllegalStateException(e);
        }
    }

    /** Wait until a continuous workload has registered its listener/routine, or fail if startup fails. */
    public void awaitStarted(WorkloadDescriptor descriptor, Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");

        WorkloadTask task = tasks.get(descriptor);

        if (task == null)
            throw new IllegalArgumentException("Workload is not registered: " + descriptor);

        long timeoutMs = timeout.toMillis();

        if (timeoutMs <= 0 || !task.started.await(timeoutMs, TimeUnit.MILLISECONDS)) {
            throwIfFailed();

            throw new IllegalStateException("Timed out waiting for workload startup: " + descriptor);
        }

        throwIfFailed();
    }

    /** Capture the current topology for an upcoming composition-specific operation. */
    public TopologySnapshot currentTopology() throws Exception {
        requireRunning();
        return topologyProvider.snapshot();
    }

    /**
     * Assert that every expected workload succeeded at least once on every applicable composition.
     *
     * @param expected Topology to applicable workload descriptors.
     */
    public void assertCoverage(Map<TopologySnapshot, ? extends Collection<WorkloadDescriptor>> expected) {
        throwIfFailed();

        List<String> missing = new ArrayList<>();

        for (Map.Entry<TopologySnapshot, ? extends Collection<WorkloadDescriptor>> entry : expected.entrySet()) {
            for (WorkloadDescriptor descriptor : entry.getValue()) {
                long cnt = successCount(descriptor, entry.getKey());

                if (cnt == 0)
                    missing.add(descriptor + " on " + entry.getKey());
            }
        }

        if (!missing.isEmpty())
            throw new IllegalStateException("Workload coverage is incomplete: " + missing);
    }

    /** @return Successful execution count. */
    public long successCount(WorkloadDescriptor descriptor, TopologySnapshot topology) {
        LongAdder cnt = successes.get(new CoverageKey(descriptor, topology));

        return cnt == null ? 0 : cnt.sum();
    }

    /** @return Immutable successful execution counts grouped by workload descriptor and topology. */
    public Map<WorkloadDescriptor, Map<TopologySnapshot, Long>> coverage() {
        Map<WorkloadDescriptor, Map<TopologySnapshot, Long>> result = new LinkedHashMap<>();

        for (Map.Entry<CoverageKey, LongAdder> entry : successes.entrySet()) {
            CoverageKey key = entry.getKey();
            Map<TopologySnapshot, Long> byTop = result.computeIfAbsent(key.descriptor,
                descriptor -> new LinkedHashMap<>());

            byTop.put(key.topology, entry.getValue().sum());
        }

        Map<WorkloadDescriptor, Map<TopologySnapshot, Long>> immutable = new LinkedHashMap<>();

        result.forEach((descriptor, counts) -> immutable.put(descriptor, Collections.unmodifiableMap(counts)));

        return Collections.unmodifiableMap(immutable);
    }

    /** Fail if any background workload has failed. */
    public void throwIfFailed() {
        WorkloadFailure failure = failures.peek();

        if (failure != null) {
            IllegalStateException ex = new IllegalStateException(
                "RU/RD workload failed [descriptor=" + failure.descriptor + ", topology=" + failure.topology + ']',
                failure.cause
            );

            boolean first = true;

            for (WorkloadFailure other : failures) {
                if (first)
                    first = false;
                else
                    ex.addSuppressed(
                        new IllegalStateException(
                            "Additional workload failure [descriptor="
                                + other.descriptor + ", topology=" + other.topology + ']',
                            other.cause
                        )
                    );
            }

            throw ex;
        }
    }

    /**
     * Pause new workload API calls and wait for active calls to finish. Use around intentional cluster state
     * changes (for example, deactivation) whose expected behavior is distinct from an unexpected user-load error.
     *
     * @param timeout Maximum wait for in-flight operations to drain.
     */
    public void pause(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");

        long timeoutMs = timeout.toMillis();

        if (timeoutMs <= 0)
            throw new IllegalArgumentException("Pause timeout must be at least one millisecond");

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);

        try {
            synchronized (stateMux) {
                requireRunning();
                paused = true;

                while (activeOperations > 0) {
                    long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());

                    if (remainingMs <= 0)
                        throw new IllegalStateException("Timed out draining active workload operations [active="
                            + activeOperations + ']');

                    stateMux.wait(remainingMs);
                }
            }
        }
        catch (InterruptedException | RuntimeException e) {
            synchronized (stateMux) {
                paused = false;
                stateMux.notifyAll();
            }

            throw e;
        }

        throwIfFailed();
    }

    /** Resume operations after a planned state transition has completed. */
    public void resume() {
        synchronized (stateMux) {
            if (closing.get())
                throw new IllegalStateException("Cannot resume a closed workload runner");

            paused = false;
            stateMux.notifyAll();
        }
    }

    /** {@inheritDoc} */
    @Override public void close() {
        if (!closing.compareAndSet(false, true))
            return;

        synchronized (stateMux) {
            stateMux.notifyAll();
        }

        for (WorkloadTask task : tasks.values()) {
            task.stopped.set(true);
            task.stopLatch.countDown();
            task.started.countDown();

            if (task.scheduled != null)
                task.scheduled.cancel(true);

            if (task.continuous != null)
                task.continuous.cancel(true);
        }

        periodicExecutor.shutdownNow();
        continuousExecutor.shutdownNow();

        boolean terminated = awaitTermination(periodicExecutor) & awaitTermination(continuousExecutor);

        if (!terminated) {
            failures.add(
                new WorkloadFailure(
                    null,
                    null,
                    new IllegalStateException("Workload workers did not terminate within the shutdown timeout")
                )
            );
        }

        throwIfFailed();
    }

    /** Register a unique workload identity. */
    private WorkloadTask register(WorkloadDescriptor descriptor) {
        Objects.requireNonNull(descriptor, "descriptor");

        WorkloadTask task = new WorkloadTask();

        synchronized (stateMux) {
            requireRunning();

            if (tasks.putIfAbsent(descriptor, task) != null)
                throw new IllegalArgumentException("Workload descriptor is already registered: " + descriptor);
        }

        return task;
    }

    /** Record a successful execution. */
    private void recordSuccess(WorkloadDescriptor descriptor, TopologySnapshot topology) {
        successes.computeIfAbsent(new CoverageKey(descriptor, topology), key -> new LongAdder()).increment();
    }

    /** Run one user API call under the pause gate and attribute success to its start composition. */
    private void executeOperation(
        WorkloadDescriptor descriptor,
        WorkloadOperation operation,
        @Nullable TopologySnapshot requiredComposition
    ) throws Exception {
        synchronized (stateMux) {
            while (paused && !closing.get())
                stateMux.wait();

            if (closing.get())
                throw new InterruptedException("Workload runner is closing");

            throwIfFailed();

            activeOperations++;
        }

        try {
            TopologySnapshot top = topologyProvider.snapshot();

            if (requiredComposition != null && !requiredComposition.equals(top)) {
                throw new IllegalStateException("Cluster composition changed before once-per-composition operation "
                    + "[expected=" + requiredComposition + ", actual=" + top + ']');
            }

            operation.execute(new WorkloadContext(descriptor, top));

            if (requiredComposition != null) {
                TopologySnapshot after = topologyProvider.snapshot();

                if (!requiredComposition.equals(after)) {
                    throw new IllegalStateException("Cluster composition changed during once-per-composition operation "
                        + "[expected=" + requiredComposition + ", actual=" + after + ']');
                }
            }

            recordSuccess(descriptor, top);
        }
        finally {
            synchronized (stateMux) {
                activeOperations--;
                stateMux.notifyAll();
            }
        }
    }

    /** Stop scheduling and preserve the first worker failure. */
    private void fail(WorkloadTask failedTask, Throwable cause) {
        failedTask.stopped.set(true);
        failedTask.started.countDown();

        TopologySnapshot top = null;

        try {
            top = topologyProvider.snapshot();
        }
        catch (Throwable snapshotError) {
            cause.addSuppressed(snapshotError);
        }

        recordFailure(findDescriptor(failedTask), top, cause);
    }

    /** Preserve a synchronous operation failure and stop all other workload work. */
    private void recordFailure(WorkloadDescriptor descriptor, TopologySnapshot top, Throwable cause) {
        failures.add(new WorkloadFailure(descriptor, top, cause));

        synchronized (stateMux) {
            paused = false;
            stateMux.notifyAll();
        }

        for (WorkloadTask task : tasks.values()) {
            task.stopped.set(true);
            task.stopLatch.countDown();
            task.started.countDown();

            if (task.scheduled != null)
                task.scheduled.cancel(true);

            if (task.continuous != null)
                task.continuous.cancel(true);
        }
    }

    /** Find the descriptor associated with a task. */
    private WorkloadDescriptor findDescriptor(WorkloadTask task) {
        for (Map.Entry<WorkloadDescriptor, WorkloadTask> entry : tasks.entrySet()) {
            if (entry.getValue() == task)
                return entry.getKey();
        }

        return null;
    }

    /** Wait for executor termination with a fixed bounded timeout. */
    private static boolean awaitTermination(ExecutorService executor) {
        try {
            return executor.awaitTermination(10, TimeUnit.SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();

            return false;
        }
    }

    /** Ensure no new work can be registered after shutdown. */
    private void requireRunning() {
        if (closing.get())
            throw new IllegalStateException("Workload runner is closed");
    }

    /** Create a daemon worker thread with a diagnostic name. */
    private static Thread workloadThread(Runnable runnable, String name) {
        Thread thread = new Thread(runnable, name);

        thread.setDaemon(true);

        return thread;
    }

    /** Supplies an immutable view of the currently joined topology. */
    @FunctionalInterface
    public interface TopologyProvider {
        /** @return Current topology snapshot. */
        TopologySnapshot snapshot() throws Exception;
    }

    /** Executes one user operation. */
    @FunctionalInterface
    public interface WorkloadOperation {
        /** Execute one operation. */
        void execute(WorkloadContext context) throws Exception;
    }

    /** Runs until closed or failed; call {@link WorkloadContext#markStarted()} after listener registration and
     * {@link WorkloadContext#execute(WorkloadOperation)} from callbacks. */
    @FunctionalInterface
    public interface ContinuousWorkload {
        /** Run a continuous operation. */
        void run(WorkloadContext context, CountDownLatch stopLatch) throws Exception;
    }

    /** Java client kind used by the current RU/RD workload scope. */
    public enum ClientType {
        /** Java thick client node. */
        THICK,

        /** Java thin client. */
        THIN
    }

    /** Stable workload identity, used for coverage aggregation. */
    public record WorkloadDescriptor(String clientName, String clientVersion, ClientType clientType, String operation) {
        /** */
        public WorkloadDescriptor {
            if (clientName == null || clientName.isBlank() || clientVersion == null || clientVersion.isBlank()
                || clientType == null || operation == null || operation.isBlank())
                throw new IllegalArgumentException("Client identity, type, version and operation are required");
        }
    }

    /** A node in an observed topology. */
    public record NodeIdentity(String consistentId, String version, boolean client) {
        /** */
        public NodeIdentity {
            if (consistentId == null || version == null)
                throw new IllegalArgumentException("Node consistent ID and version are required");
        }
    }

    /** Immutable topology composition, independent of discovery-event ordering. */
    public record TopologySnapshot(List<NodeIdentity> nodes) {
        /** */
        public TopologySnapshot {
            Objects.requireNonNull(nodes, "nodes");

            List<NodeIdentity> sorted = new ArrayList<>(nodes);

            sorted.sort(Comparator.comparing(NodeIdentity::consistentId)
                .thenComparing(NodeIdentity::client)
                .thenComparing(NodeIdentity::version));

            nodes = Collections.unmodifiableList(sorted);
        }
    }

    /** Operation context. */
    public final class WorkloadContext {
        /** Workload identity. */
        private final WorkloadDescriptor descriptor;

        /** Captured topology for the user operation, if available. */
        private final TopologySnapshot capturedTopology;

        /** @param descriptor Workload. @param capturedTopology Topology captured at operation start. */
        private WorkloadContext(WorkloadDescriptor descriptor, @Nullable TopologySnapshot capturedTopology) {
            this.descriptor = descriptor;
            this.capturedTopology = capturedTopology;
        }

        /** @return Workload descriptor. */
        public WorkloadDescriptor descriptor() {
            return descriptor;
        }

        /** @return Current topology. */
        public TopologySnapshot topology() throws Exception {
            return capturedTopology == null ? topologyProvider.snapshot() : capturedTopology;
        }

        /** Execute an API call under the pause gate, record its topology and propagate failures. */
        public void execute(WorkloadOperation operation) throws Exception {
            executeOperation(descriptor, operation, null);
        }

        /** Signal successful registration of a continuous listener or routine. */
        public void markStarted() {
            WorkloadTask task = tasks.get(descriptor);

            if (task != null)
                task.started.countDown();
        }

    }

    /** Internal task lifecycle. */
    private static class WorkloadTask {
        /** Cancellation flag. */
        private final AtomicBoolean stopped = new AtomicBoolean();

        /** Continuous listener/routine startup barrier. */
        private final CountDownLatch started = new CountDownLatch(1);

        /** Signals continuous workloads to finish. */
        private final CountDownLatch stopLatch = new CountDownLatch(1);

        /** Periodic handle. */
        private volatile ScheduledFuture<?> scheduled;

        /** Continuous worker. */
        private volatile Future<?> continuous;
    }

    /** Workload error details. */
    private record WorkloadFailure(WorkloadDescriptor descriptor, TopologySnapshot topology, Throwable cause) { }

    /** Coverage key. */
    private record CoverageKey(WorkloadDescriptor descriptor, TopologySnapshot topology) { }
}
