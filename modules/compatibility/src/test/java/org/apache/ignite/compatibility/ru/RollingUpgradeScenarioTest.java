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

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.compatibility.ru.RollingUpgradeWorkloadRunner.ClientType;
import org.apache.ignite.compatibility.ru.RollingUpgradeWorkloadRunner.NodeIdentity;
import org.apache.ignite.compatibility.ru.RollingUpgradeWorkloadRunner.TopologySnapshot;
import org.apache.ignite.compatibility.ru.RollingUpgradeWorkloadRunner.WorkloadDescriptor;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.util.CommonUtils;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteProductVersion;
import org.junit.Assume;
import org.junit.Test;

import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;
import static org.apache.ignite.testframework.GridTestUtils.DFLT_TEST_TIMEOUT;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Rolling upgrade from a configured source version to the version under test, with parallel operations. */
public class RollingUpgradeScenarioTest extends RollingUpgradeAbstractTest {
    /** Smoke cache name. */
    private static final String CACHE_NAME = "ru-scenario-cache";

    /** Number of server nodes. */
    private static final int SERVER_COUNT = 4;

    /** Seed entries for rebalancing. */
    private static final int SEED_ENTRY_COUNT = 1_000;

    /** Concurrent operation workers. */
    private static final int OPERATION_WORKER_COUNT = Integer.getInteger("ru.operation.worker.count", 4);

    /** Configured source version X. */
    private static final String SOURCE_VERSION = System.getProperty("ru.source.version");

    /** Operation interval, shorter than timeout pacing. */
    private static final long OPERATION_INTERVAL_MS = Long.getLong("ru.operation.interval.ms", 100L);

    /** Delay between server replacements. */
    private static final long UPGRADE_INTERVAL_MS = Long.getLong("ru.upgrade.interval.ms", 2_000L);

    /** Maximum wait for topology, rebalance and workload coverage. */
    private static final long TOPOLOGY_TIMEOUT_MS = Long.getLong("ru.topology.timeout.ms", DFLT_TEST_TIMEOUT);

    /** Maximum time for one scenario test. */
    private static final long TEST_TIMEOUT_MS = TimeUnit.MINUTES.toMillis(20);

    /** Use persistent nodes. */
    private static final boolean PERSISTENCE = Boolean.getBoolean("ru.persistence.enabled");

    /** Controls when the next server replacement starts. */
    private static final ReplacementPacing PACING = ReplacementPacing.valueOf(
        System.getProperty("ru.replacement.pacing", ReplacementPacing.REBALANCE.name())
    );

    /** Replace each X server with Y while parallel operations run. */
    @Test
    public void testRollingUpgradeWithParallelOperations() throws Exception {
        runRollingUpgradeScenario(true);
    }

    /** Upgrade half the servers to Y, then roll them back to X while parallel operations run. */
    @Test
    public void testRollingDowngradeWithParallelOperations() throws Exception {
        runRollingUpgradeScenario(false);
    }

    /** Run a full upgrade or a half-upgrade rollback. */
    private void runRollingUpgradeScenario(boolean upgrade) throws Exception {
        Assume.assumeTrue("Set -Dru.source.version to an upgrade-capable Ignite version", SOURCE_VERSION != null
            && !SOURCE_VERSION.isBlank());

        IgniteProductVersion xVer = IgniteProductVersion.fromString(SOURCE_VERSION);
        IgniteProductVersion yVer = IgniteProductVersion.fromString(VER_STR);

        String verMsg = "Source version must precede the test version [X=" + SOURCE_VERSION + ", Y=" + VER_STR + ']';

        Assume.assumeTrue(verMsg, xVer.compareToIgnoreTimestamp(yVer) < 0);

        if (OPERATION_WORKER_COUNT <= 0 || OPERATION_INTERVAL_MS <= 0 || UPGRADE_INTERVAL_MS <= 0
            || TOPOLOGY_TIMEOUT_MS <= 0)
            throw new IllegalArgumentException("RU operation worker count, intervals and timeouts must be positive");

        if (PACING == ReplacementPacing.TIMEOUT && OPERATION_INTERVAL_MS >= UPGRADE_INTERVAL_MS)
            throw new IllegalArgumentException("Operation interval must be shorter than RU upgrade interval");

        Path workDir = PERSISTENCE ? Files.createTempDirectory("ignite-ru-scenario-") : null;

        List<String> servers = serverNames();
        List<String> observers = new ArrayList<>(servers);
        List<String> allNodes = new ArrayList<>(servers);

        Map<String, String> serverVersions = new HashMap<>();

        List<TopologySnapshot> compositions = new ArrayList<>();

        IgniteClient thin = null;

        RollingUpgradeWorkloadRunner workload = null;

        try {
            startSourceServers(servers, workDir);

            startUpgradeNode(clientNodeIndex(0), SOURCE_VERSION, "ru-client-x", true, false, null);

            for (int i = 0; i < SERVER_COUNT; i++)
                serverVersions.put(serverConsistentId(i), SOURCE_VERSION);

            allNodes.add(clientNodeName(0));

            awaitCompatibilityServers(servers.get(0), serverVersions, TOPOLOGY_TIMEOUT_MS);
            awaitCompatibilityTopology(allNodes, expectedTopology(serverVersions, true, false), TOPOLOGY_TIMEOUT_MS);

            enableUpgrade(serverNodeIndex(0));

            startUpgradeNode(clientNodeIndex(1), VER_STR, "ru-client-y", true, false, null);
            allNodes.add(clientNodeName(1));

            TopologySnapshot cur = expectedTopology(serverVersions, true, true);

            awaitCompatibilityTopology(allNodes, cur, TOPOLOGY_TIMEOUT_MS);

            thin = Ignition.startClient(new ClientConfiguration().setAddresses(serverClientAddresses().toArray(new String[0])));

            ClientCache<Integer, Integer> cache = thin.createCache(
                new ClientCacheConfiguration().setName(CACHE_NAME).setBackups(1).setAtomicityMode(CacheAtomicityMode.TRANSACTIONAL)
            );

            for (int i = 0; i < SEED_ENTRY_COUNT; i++)
                cache.put(i, i);

            List<WorkloadDescriptor> putWorkloads = putWorkloads();

            WorkloadDescriptor perComposition = new WorkloadDescriptor(
                "thin-y",
                versionKey(VER_STR),
                ClientType.THIN,
                "cache-put-per-composition"
            );

            AtomicInteger key = new AtomicInteger(SEED_ENTRY_COUNT);

            workload = workloadRunner(observers, "ru-operation", OPERATION_WORKER_COUNT);

            RollingUpgradeWorkloadRunner activeWorkload = workload;

            for (WorkloadDescriptor descriptor : putWorkloads) {
                workload.startPeriodic(descriptor, Duration.ofMillis(OPERATION_INTERVAL_MS), ctx -> {
                    int k = key.incrementAndGet();

                    cache.put(k, k);
                });
            }

            awaitCompositionLoad(workload, putWorkloads, cache, perComposition, key, cur, compositions);

            int upgradedServerCnt = upgrade ? SERVER_COUNT : SERVER_COUNT / 2;

            for (int i = 0; i < upgradedServerCnt; i++) {
                int nodeIdx = serverNodeIndex(i);

                stopGrid(nodeIdx, false);

                startUpgradeNode(nodeIdx, VER_STR, serverConsistentId(i), false, PERSISTENCE, nodeWorkDirectory(workDir, i));

                serverVersions.put(serverConsistentId(i), VER_STR);

                awaitCompatibilityServers(servers.get((i + 1) % SERVER_COUNT), serverVersions, TOPOLOGY_TIMEOUT_MS);

                awaitCompatibilityReplacement(servers, PACING == ReplacementPacing.REBALANCE, UPGRADE_INTERVAL_MS);

                cur = expectedTopology(serverVersions, true, true);

                awaitCompatibilityTopology(allNodes, cur, TOPOLOGY_TIMEOUT_MS);

                awaitCompositionLoad(activeWorkload, putWorkloads, cache, perComposition, key, cur, compositions);
            }

            if (!upgrade) {
                for (int i = 0; i < upgradedServerCnt; i++) {
                    int nodeIdx = serverNodeIndex(i);

                    stopGrid(nodeIdx, false);

                    startUpgradeNode(nodeIdx, SOURCE_VERSION, serverConsistentId(i), false, PERSISTENCE, nodeWorkDirectory(workDir, i));

                    serverVersions.put(serverConsistentId(i), SOURCE_VERSION);

                    awaitCompatibilityServers(
                        servers.get((i + 1) % SERVER_COUNT),
                        serverVersions,
                        TOPOLOGY_TIMEOUT_MS
                    );

                    awaitCompatibilityReplacement(servers, PACING == ReplacementPacing.REBALANCE, UPGRADE_INTERVAL_MS);

                    cur = expectedTopology(serverVersions, true, true);

                    awaitCompatibilityTopology(allNodes, cur, TOPOLOGY_TIMEOUT_MS);
                    awaitCompositionLoad(activeWorkload, putWorkloads, cache, perComposition, key, cur, compositions);
                }

                workload.close();

                stopGrid(clientNodeIndex(1), false);
                allNodes.remove(clientNodeName(1));

                thin.close();
                thin = null;

                cur = expectedTopology(serverVersions, true, false);

                awaitCompatibilityTopology(allNodes, cur, TOPOLOGY_TIMEOUT_MS);
            }
            else {
                stopGrid(clientNodeIndex(0), false);

                allNodes.remove(clientNodeName(0));

                cur = expectedTopology(serverVersions, false, true);

                awaitCompatibilityTopology(allNodes, cur, TOPOLOGY_TIMEOUT_MS);
                awaitCompositionLoad(activeWorkload, putWorkloads, cache, perComposition, key, cur, compositions);
            }

            finalizeUpgrade(serverNodeIndex(0));

            for (int i = 0; i < SERVER_COUNT; i++)
                assertFalse("RU remains enabled on " + servers.get(i), upgradeEnabled(serverNodeIndex(i)));

            workload.assertCoverage(expectedCoverage(compositions, putWorkloads, perComposition));
            workload.throwIfFailed();
        }
        finally {
            try {
                if (workload != null)
                    workload.close();
            }
            finally {
                CommonUtils.close(thin, log);

                try {
                    stopAllGrids();
                }
                finally {
                    if (workDir != null)
                        U.delete(workDir.toFile());
                }
            }
        }
    }

    /** Wait for every put worker and execute the once-per-composition put. */
    private void awaitCompositionLoad(
        RollingUpgradeWorkloadRunner runner,
        List<WorkloadDescriptor> putWorkloads,
        ClientCache<Integer, Integer> cache,
        WorkloadDescriptor perComposition,
        AtomicInteger key,
        TopologySnapshot top, List<TopologySnapshot> compositions
    ) throws Exception {
        boolean compositionAlreadyCovered = compositions.contains(top);

        boolean first = runner.runOncePerComposition(perComposition, top, ctx -> {
            int k = key.incrementAndGet();

            cache.put(k, k);
        });

        assertTrue(
            "Unexpected once-per-composition result [alreadyCovered=" + compositionAlreadyCovered
                + ", topology=" + top + ']',
            first != compositionAlreadyCovered
        );

        for (WorkloadDescriptor descriptor : putWorkloads) {
            long successCnt = runner.successCount(descriptor, top);

            boolean executed = waitForCondition(
                () -> {
                    runner.throwIfFailed();

                    return runner.successCount(descriptor, top) > successCnt;
                },
                TOPOLOGY_TIMEOUT_MS,
                100
            );

            assertTrue(
                "Parallel cache.put did not run [workload=" + descriptor + ", topology=" + top + ']',
                executed
            );
        }

        if (!compositionAlreadyCovered)
            compositions.add(top);
    }

    /** Build an expected coverage matrix for every recorded topology. */
    private Map<TopologySnapshot, List<WorkloadDescriptor>> expectedCoverage(
        List<TopologySnapshot> tops,
        List<WorkloadDescriptor> putWorkloads,
        WorkloadDescriptor perComposition
    ) {
        List<WorkloadDescriptor> descriptors = new ArrayList<>(putWorkloads);

        descriptors.add(perComposition);

        Map<TopologySnapshot, List<WorkloadDescriptor>> expected = new HashMap<>();

        for (TopologySnapshot top : tops)
            expected.put(top, descriptors);

        return expected;
    }

    /** Start each source server with the same source version and independent PDS work directory. */
    private void startSourceServers(List<String> servers, Path workDir) throws Exception {
        for (int i = 0; i < servers.size(); i++)
            startUpgradeNode(serverNodeIndex(i), SOURCE_VERSION, serverConsistentId(i), false, PERSISTENCE, nodeWorkDirectory(workDir, i));
    }

    /** Stable per-server work directory; the same path is reused by its Y replacement. */
    private String nodeWorkDirectory(Path workDir, int serverIdx) {
        return workDir == null ? null : workDir.resolve(serverConsistentId(serverIdx)).toString();
    }

    /** Create one operation descriptor for each concurrent thin-client worker. */
    private List<WorkloadDescriptor> putWorkloads() {
        List<WorkloadDescriptor> descriptors = new ArrayList<>(OPERATION_WORKER_COUNT);

        for (int i = 0; i < OPERATION_WORKER_COUNT; i++)
            descriptors.add(new WorkloadDescriptor("thin-y", versionKey(VER_STR), ClientType.THIN, "cache-put-" + i));

        return descriptors;
    }

    /** Build the exact server/client composition from tracked versions. */
    private TopologySnapshot expectedTopology(Map<String, String> serverVersions, boolean xClient, boolean yClient) {
        List<NodeIdentity> nodes = new ArrayList<>();

        for (int i = 0; i < SERVER_COUNT; i++)
            nodes.add(new NodeIdentity(serverConsistentId(i), versionKey(serverVersions.get(serverConsistentId(i))), false));

        if (xClient)
            nodes.add(new NodeIdentity("ru-client-x", versionKey(SOURCE_VERSION), true));

        if (yClient)
            nodes.add(new NodeIdentity("ru-client-y", versionKey(VER_STR), true));

        return new TopologySnapshot(nodes);
    }

    /** @return Server names by index. */
    private List<String> serverNames() {
        List<String> names = new ArrayList<>(SERVER_COUNT);

        for (int i = 0; i < SERVER_COUNT; i++)
            names.add(getTestIgniteInstanceName(serverNodeIndex(i)));

        return names;
    }

    /** @return Thin client addresses for all server indices, including not-yet-started replacements. */
    private List<String> serverClientAddresses() {
        List<String> addrs = new ArrayList<>(SERVER_COUNT);

        for (int i = 0; i < SERVER_COUNT; i++)
            addrs.add(thinClientAddress(serverNodeIndex(i)));

        return addrs;
    }

    /** @return Server consistent ID. */
    private String serverConsistentId(int serverIdx) {
        return "ru-server-" + (serverIdx + 1);
    }

    /** @return Server JVM index. */
    private int serverNodeIndex(int serverIdx) {
        return serverIdx + 1;
    }

    /** @return Client JVM index. */
    private int clientNodeIndex(int clientIdx) {
        return SERVER_COUNT + clientIdx + 1;
    }

    /** @return Client JVM name. */
    private String clientNodeName(int clientIdx) {
        return getTestIgniteInstanceName(clientNodeIndex(clientIdx));
    }

    /** @return Version identity without build timestamp or hash. */
    private String versionKey(String ver) {
        IgniteProductVersion productVer = IgniteProductVersion.fromString(ver);

        return productVer.major() + "." + productVer.minor() + "." + productVer.maintenance();
    }

    /** Server replacement pacing. */
    private enum ReplacementPacing {
        /** Use a fixed inter-replacement delay. */
        TIMEOUT,

        /** Wait for exchange and rebalance. */
        REBALANCE
    }

    /** {@inheritDoc} */
    @Override protected long getTestTimeout() {
        return TEST_TIMEOUT_MS;
    }
}
