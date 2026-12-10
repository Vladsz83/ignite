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

import java.io.File;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityNodeRunner;
import org.apache.ignite.compatibility.testframework.plugins.TestCompatibilityPluginProvider;
import org.apache.ignite.compatibility.testframework.util.CompatibilityTestsUtils;
import org.apache.ignite.compatibility.testframework.util.MavenUtils;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.apache.ignite.testframework.junits.multijvm.IgniteProcessProxy;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.compatibility.testframework.junits.Dependency.APACHE_IGNITE_GROUP_ID;
import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;

/** Common base for rolling-upgrade scenarios. */
public abstract class RollingUpgradeAbstractTest extends IgniteCompatibilityAbstractTest {
    /** Maximum time for a versioned node process to finish startup. */
    private static final long NODE_START_TIMEOUT_MS = Long.getLong("ru.node.start.timeout.ms", 120_000L);

    /** Maximum time to await child-process shutdown. */
    private static final long NODE_STOP_TIMEOUT_MS = Long.getLong("ru.node.stop.timeout.ms", 60_000L);

    /** Compile dependencies of split core artifacts. */
    private static final List<Dependency> SPLIT_CORE_DEPENDENCIES = List.of(
        new Dependency("commons", "ignite-commons", false),
        new Dependency("binary/api", "ignite-binary-api", false),
        new Dependency("binary/impl", "ignite-binary-impl", false),
        new Dependency("unsafe", "ignite-grid-unsafe", false),
        new Dependency("thin-client/api", "ignite-thin-client-api", false),
        new Dependency("thin-client/impl", "ignite-thin-client-impl", false),
        new Dependency("nio", "ignite-nio", false)
    );

    /** Started versioned nodes, in startup order. */
    private final Map<String, IgniteProcessProxy> remoteNodes = new LinkedHashMap<>();

    /**
     * Additional versioned modules for source builds with split core artifacts. The test configuration
     * explicitly selects this layout because a version number alone does not identify the module layout.
     */
    @Override protected Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        String modularProp = System.getProperty("ru.source.modular");
        boolean modular = modularProp == null
            ? IgniteProductVersion.fromString(ver).compareToIgnoreTimestamp(
                IgniteProductVersion.fromString("2.19.0")) >= 0
            : Boolean.parseBoolean(modularProp);

        if (modular)
            deps.addAll(SPLIT_CORE_DEPENDENCIES);

        return deps;
    }

    /** {@inheritDoc} */
    @Override protected long getNodeJoinTimeout() {
        return NODE_START_TIMEOUT_MS;
    }

    /** Start a child process with the rolling-upgrade runner. */
    @Override protected IgniteEx startGrid(
        String igniteInstanceName,
        String ver,
        IgniteInClosure<IgniteConfiguration> cfgClo,
        IgniteInClosure<Ignite> clo
    ) throws Exception {
        assert isMultiJvm() : "MultiJvm mode must be switched on for the node stop properly.";
        assert !igniteInstanceName.equals(getTestIgniteInstanceName(0))
            : "Use default instance name for local nodes only.";

        String cfgCloPath = IgniteCompatibilityNodeRunner.storeToFile(cfgClo);
        String cloPath = IgniteCompatibilityNodeRunner.storeToFile(clo);

        IgniteConfiguration cfg = getConfiguration(igniteInstanceName);
        ListeningTestLogger listeningLog = new ListeningTestLogger(log);

        IgniteProcessProxy ignite = new IgniteProcessProxy(
            cfg,
            listeningLog,
            locJvmInstance == null ? null : () -> locJvmInstance,
            true
        ) {
            @Override protected IgniteLogger logger(IgniteLogger log, Object ctgr) {
                return listeningLog.getLogger(ctgr + "#" + ver.replaceAll("\\.", "_"));
            }

            @Override protected String igniteNodeRunnerClassName() {
                return RollingUpgradeNodeRunner.class.getCanonicalName();
            }

            @Override protected String params(IgniteConfiguration cfg, boolean resetDiscovery) {
                return cfgCloPath + " " + igniteInstanceName + " "
                    + getId() + " "
                    + (rmJvmInstance == null ? getId() : ((IgniteProcessProxy)rmJvmInstance).getId()) + " "
                    + ver
                    + (cloPath == null ? "" : " " + cloPath);
            }

            @Override protected Collection<String> filteredJvmArgs() throws Exception {
                return getProcessProxyJvmArgs(ver);
            }
        };

        if (locJvmInstance == null) {
            UUID nodeId = ignite.getId();

            LogListener listener = LogListener.matches(SYNCHRONIZATION_LOG_MESSAGE + nodeId).build();
            long joinTimeout = getNodeJoinTimeout();
            listeningLog.registerListener(listener);

            assertTrue(
                "Node has not joined [id=" + nodeId + "]/"
                    + "or does not completed its startup during timeout: " + joinTimeout + " ms.",
                listener.check(joinTimeout)
            );

            listeningLog.clearListeners();
        }

        if (rmJvmInstance == null)
            rmJvmInstance = ignite;

        return ignite;
    }

    /** Build classpaths for versioned child nodes. */
    @Override protected Collection<String> getProcessProxyJvmArgs(String ver) throws Exception {
        if (VER_STR.equals(ver)) {
            String clsPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));

            return new ArrayList<>(List.of("-ea", "-cp", clsPath));
        }

        Collection<String> filteredJvmArgs = new ArrayList<>();

        filteredJvmArgs.add("-ea");

        for (String arg : U.jvmArgs()) {
            if (arg.startsWith("-Xmx") || arg.startsWith("-Xms") || arg.startsWith("--add-opens")
                || arg.startsWith("--add-exports") || arg.startsWith("--add-modules")
                || arg.startsWith("--patch-module") || arg.startsWith("--add-reads"))
                filteredJvmArgs.add(arg);
        }

        Collection<Dependency> dependencies = getDependencies(ver);

        Set<String> excluded = getExcluded(ver, dependencies);

        StringBuilder clsPath = new StringBuilder();

        String surefireCp = System.getProperty("surefire.test.class.path");

        if (surefireCp != null) {
            for (String path : surefireCp.split(Pattern.quote(File.pathSeparator))) {
                String normalized = path.replace('\\', '/');

                if (excluded.stream().noneMatch(normalized::contains))
                    clsPath.append(path).append(File.pathSeparator);
            }
        }
        else {
            for (URL url : CompatibilityTestsUtils.classLoaderUrls(getClass().getClassLoader())) {
                String path = new File(url.toURI()).getPath();
                String normalized = path.replace('\\', '/');

                if (excluded.stream().noneMatch(normalized::contains))
                    clsPath.append(path).append(File.pathSeparator);
            }
        }

        for (Dependency dependency : dependencies) {
            clsPath.append(
                MavenUtils.getPathToArtifact(
                    dependency.version() == null ? APACHE_IGNITE_GROUP_ID : dependency.groupId(),
                    dependency.artifactId(),
                    dependency.version() == null ? ver : dependency.version(),
                    dependency.classifier()
                )
            ).append(File.pathSeparator);
        }

        filteredJvmArgs.add("-cp");
        filteredJvmArgs.add(clsPath.toString());

        Collection<String> jvmParams = getJvmParams();

        if (jvmParams != null)
            filteredJvmArgs.addAll(jvmParams);

        return filteredJvmArgs;
    }

    /**
     * Start a server or client in its own JVM. Reusing the consistent ID and work directory on a restart
     * allows the replacement node to reuse persistent data.
     *
     * @param idx Node index, greater than zero.
     * @param ver Ignite version or {@link org.apache.ignite.internal.IgniteVersionUtils#VER_STR} for this build.
     * @param consistentId Stable node identity.
     * @param client Whether this is a client node.
     * @param persistence Whether the default data region is persistent.
     * @param workDir Node work directory, or {@code null} for the framework default.
     * @return Remote node proxy.
     * @throws Exception If startup fails.
     */
    protected IgniteEx startUpgradeNode(
        int idx,
        String ver,
        String consistentId,
        boolean client,
        boolean persistence,
        @Nullable String workDir
    ) throws Exception {
        return startUpgradeNode(
            idx,
            ver,
            consistentId,
            client,
            persistence,
            workDir,
            List.of("127.0.0.1:47500..47599"),
            null
        );
    }

    /** @param idx Compatibility node index. @return Locally reachable thin-client address for that node. */
    protected String thinClientAddress(int idx) {
        if (idx <= 0 || idx > 1000)
            throw new IllegalArgumentException("Compatibility node index is out of range: " + idx);

        return "127.0.0.1:" + (ClientConnectorConfiguration.DFLT_PORT + idx);
    }

    /**
     * Start a versioned node with custom discovery addresses and additional configuration.
     * The additional closure is executed inside the child JVM after the defaults are applied.
     *
     * @param idx Node index, greater than zero.
     * @param ver Ignite version.
     * @param consistentId Stable node identity.
     * @param client Client mode.
     * @param persistence Whether the default data region is persistent.
     * @param workDir Node work directory, or {@code null}.
     * @param discoveryAddrs Discovery addresses shared by the cluster.
     * @param configure Additional node configuration, or {@code null}.
     * @return Remote node proxy.
     * @throws Exception If startup fails.
     */
    protected IgniteEx startUpgradeNode(
        int idx,
        String ver,
        String consistentId,
        boolean client,
        boolean persistence,
        @Nullable String workDir,
        Collection<String> discoveryAddrs,
        @Nullable IgniteInClosure<IgniteConfiguration> configure
    ) throws Exception {
        if (idx <= 0)
            throw new IllegalArgumentException("Compatibility node index must be greater than zero: " + idx);

        if (discoveryAddrs.isEmpty())
            throw new IllegalArgumentException("Discovery addresses must not be empty");

        try {
            IgniteEx node = startGrid(
                idx,
                ver,
                new NodeConfiguration(
                    idx,
                    consistentId,
                    client,
                    persistence,
                    workDir,
                    new ArrayList<>(discoveryAddrs),
                    configure
                )
            );

            remoteNodes.put(node.name(), (IgniteProcessProxy)node);

            return node;
        }
        catch (Exception | Error e) {
            try {
                IgniteProcessProxy.kill(getTestIgniteInstanceName(idx));
            }
            catch (Throwable cleanupErr) {
                e.addSuppressed(cleanupErr);
            }

            throw e;
        }
    }

    /** Send a control command and return its boolean result. */
    protected boolean rollingUpgradeCommand(String nodeName, String cmd) throws Exception {
        String result = rollingUpgradeCommand(nodeName, cmd, NODE_JOIN_TIMEOUT);

        if ("true".equals(result))
            return true;

        if ("false".equals(result))
            return false;

        throw new IllegalStateException("Unexpected boolean response [node=" + nodeName
            + ", command=" + cmd + ", response=" + result + ']');
    }

    /** Send a command and return its response text. */
    private String rollingUpgradeCommand(String nodeName, String cmd, long timeout) throws Exception {
        String id = UUID.randomUUID().toString();
        String prefix = "[Compatibility] RU " + id + ' ';

        CompletableFuture<String> res = new CompletableFuture<>();

        IgniteProcessProxy remote = requiredRemoteNode(nodeName);

        ListeningTestLogger remoteLog = (ListeningTestLogger)remote.log();

        Consumer<String> listener = msg -> {
            int idx = msg.indexOf(prefix);

            if (idx >= 0)
                res.complete(msg.substring(idx + prefix.length()));
        };

        remoteLog.registerListener(listener);

        try {
            synchronized (remote) {
                remote.getProcess().getProcess().getOutputStream().write(
                    ("RU " + id + ' ' + cmd + '\n').getBytes(StandardCharsets.UTF_8)
                );
                remote.getProcess().getProcess().getOutputStream().flush();
            }

            String result = res.get(timeout, TimeUnit.MILLISECONDS);

            if (result.startsWith("OK "))
                return result.substring(3);

            throw new IllegalStateException("Control command failed [node=" + nodeName
                + ", command=" + cmd + ", response=" + result + ']');
        }
        finally {
            remoteLog.unregisterListener(listener);
        }
    }

    /** Get a tracked child process. */
    private IgniteProcessProxy requiredRemoteNode(String nodeName) {
        IgniteProcessProxy remote = remoteNodes.get(nodeName);

        if (remote == null)
            throw new IllegalStateException("Compatibility node is not running: " + nodeName);

        return remote;
    }

    /** Wait for stable topology, exchange and rebalance. */
    protected void awaitCompatibilityRebalance(Collection<String> nodeNames, long timeout) throws Exception {
        if (nodeNames.isEmpty() || timeout <= 0)
            throw new IllegalArgumentException("Nodes and positive timeout are required");

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);

        do {
            boolean ready = true;

            String initTop = null;

            for (String nodeName : nodeNames) {
                long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());

                if (remaining <= 0) {
                    ready = false;
                    break;
                }

                String top = rollingUpgradeCommand(nodeName, "topology", remaining);

                if (initTop == null)
                    initTop = top;
                else if (!initTop.equals(top)) {
                    ready = false;
                    break;
                }

                remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());

                if (remaining <= 0 || !Boolean.parseBoolean(rollingUpgradeCommand(nodeName, "ready", remaining))) {
                    ready = false;
                    break;
                }
            }

            if (ready) {
                for (String nodeName : nodeNames) {
                    long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());

                    if (remaining <= 0 || !initTop.equals(
                        rollingUpgradeCommand(nodeName, "topology", remaining))) {
                        ready = false;
                        break;
                    }
                }

                if (ready)
                    return;
            }

            Thread.sleep(200);
        }
        while (System.nanoTime() < deadline);

        throw new IllegalStateException("Timed out waiting for compatibility nodes to rebalance: " + nodeNames);
    }

    /** Wait for the expected server IDs and versions. */
    protected void awaitCompatibilityServers(String observer, Map<String, String> expected, long timeout) throws Exception {
        if (expected.isEmpty() || timeout <= 0)
            throw new IllegalArgumentException("Expected servers and positive timeout are required");

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);

        String top = "not observed";

        do {
            long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());

            if (remaining <= 0)
                break;

            top = rollingUpgradeCommand(observer, "topology", remaining);

            Map<String, String> servers = new LinkedHashMap<>();

            String[] entries = top.split(";");

            for (int i = 1; i < entries.length; i++) {
                String[] fields = entries[i].split(",", -1);

                if (fields.length != 4)
                    throw new IllegalStateException("Invalid topology response: " + top);

                if (!Boolean.parseBoolean(fields[2])) {
                    String consistentId = new String(Base64.getUrlDecoder().decode(fields[1]), StandardCharsets.UTF_8);

                    servers.put(consistentId, fields[3]);
                }
            }

            boolean matches = servers.size() == expected.size();

            for (Map.Entry<String, String> entry : expected.entrySet()) {
                String actual = servers.get(entry.getKey());

                if (actual == null || IgniteProductVersion.fromString(actual)
                    .compareToIgnoreTimestamp(IgniteProductVersion.fromString(entry.getValue())) != 0) {
                    matches = false;
                    break;
                }
            }

            if (matches)
                return;

            Thread.sleep(200);
        }
        while (System.nanoTime() < deadline);

        throw new IllegalStateException("Timed out waiting for remote server topology [expected=" + expected
            + ", observed=" + top + ']');
    }

    /** Get a topology snapshot from one available child. */
    protected RollingUpgradeWorkloadRunner.TopologySnapshot compatibilityTopologySnapshot(String observer) {
        return compatibilityTopologySnapshot(List.of(observer));
    }

    /** Get a topology snapshot from the first available child. */
    protected RollingUpgradeWorkloadRunner.TopologySnapshot compatibilityTopologySnapshot(Collection<String> observers) {
        if (observers.isEmpty())
            throw new IllegalArgumentException("At least one topology observer is required");

        Exception failure = null;

        String result = null;

        for (String observer : observers) {
            try {
                result = rollingUpgradeCommand(observer, "topology", NODE_JOIN_TIMEOUT);

                break;
            }
            catch (Exception e) {
                if (failure == null)
                    failure = e;
                else
                    failure.addSuppressed(e);
            }
        }

        if (result == null)
            throw new IllegalStateException("Unable to query topology from any compatibility observer", failure);

        String[] entries = result.split(";");

        List<RollingUpgradeWorkloadRunner.NodeIdentity> nodes = new ArrayList<>();

        for (int i = 1; i < entries.length; i++) {
            String[] fields = entries[i].split(",", -1);

            if (fields.length != 4)
                throw new IllegalStateException("Invalid topology response from observers " + observers + ": " + result);

            String consistentId = new String(Base64.getUrlDecoder().decode(fields[1]), StandardCharsets.UTF_8);

            nodes.add(
                new RollingUpgradeWorkloadRunner.NodeIdentity(
                    consistentId,
                    fields[3],
                    Boolean.parseBoolean(fields[2])
                )
            );
        }

        if (nodes.isEmpty())
            throw new IllegalStateException("Remote topology is empty [observers=" + observers + ']');

        return new RollingUpgradeWorkloadRunner.TopologySnapshot(nodes);
    }

    /** Wait for the expected topology. */
    protected void awaitCompatibilityTopology(
        Collection<String> observers,
        RollingUpgradeWorkloadRunner.TopologySnapshot expected,
        long timeout
    ) throws Exception {
        if (observers.isEmpty() || timeout <= 0)
            throw new IllegalArgumentException("Observers and positive timeout are required");

        Exception[] lastError = new Exception[1];

        boolean matched = GridTestUtils.waitForCondition(
            () -> {
                try {
                    return expected.equals(compatibilityTopologySnapshot(observers));
                }
                catch (Exception e) {
                    lastError[0] = e;

                    return false;
                }
            },
            timeout,
            100
        );

        if (!matched) {
            throw new IllegalStateException("Timed out waiting for remote topology [expected=" + expected
                + (lastError[0] == null ? "" : ", lastError=" + lastError[0]) + ']');
        }
    }

    /** Wait before the next replacement. */
    protected void awaitCompatibilityReplacement(Collection<String> nodeNames, boolean waitRebalance, long timeout) throws Exception {
        if (timeout <= 0)
            throw new IllegalArgumentException("Timeout must be positive");

        if (waitRebalance)
            awaitCompatibilityRebalance(nodeNames, timeout);
        else
            Thread.sleep(timeout);
    }

    /** Stop a child node gracefully. */
    @Override protected void stopGrid(@Nullable String nodeName, boolean cancel, boolean awaitTop) {
        IgniteProcessProxy remote = remoteNodes.get(nodeName);

        if (remote == null) {
            super.stopGrid(nodeName, cancel, awaitTop);

            return;
        }

        try {
            Process proc = remote.getProcess().getProcess();

            synchronized (remote) {
                proc.getOutputStream().write(("STOP " + cancel + '\n').getBytes(StandardCharsets.UTF_8));
                proc.getOutputStream().flush();
            }

            if (!proc.waitFor(NODE_STOP_TIMEOUT_MS, TimeUnit.MILLISECONDS))
                throw new IllegalStateException("Remote process did not stop [name=" + nodeName + ']');

            if (proc.exitValue() != 0) {
                throw new IllegalStateException("Remote process exited with an error [name=" + nodeName
                    + ", exitCode=" + proc.exitValue() + ']');
            }

            IgniteProcessProxy.kill(nodeName);
            remoteNodes.remove(nodeName);

            if (remote == rmJvmInstance)
                rmJvmInstance = remoteNodes.isEmpty() ? null : remoteNodes.values().iterator().next();
        }
        catch (Exception e) {
            throw new IllegalStateException("Failed to stop compatibility node: " + nodeName, e);
        }
    }

    /** Stop all tracked child nodes. */
    @Override protected void stopAllGrids(boolean cancel) {
        RuntimeException failure = null;

        for (String nodeName : new ArrayList<>(remoteNodes.keySet())) {
            try {
                stopGrid(nodeName, cancel, false);
            }
            catch (RuntimeException e) {
                if (failure == null)
                    failure = e;
                else
                    failure.addSuppressed(e);
            }
        }

        try {
            super.stopAllGrids(cancel);
        }
        catch (RuntimeException e) {
            if (failure == null)
                failure = e;
            else
                failure.addSuppressed(e);
        }
        finally {
            remoteNodes.clear();
            locJvmInstance = null;
            rmJvmInstance = null;
        }

        if (failure != null)
            throw failure;
    }

    /** Enable rolling upgrade on an existing server and require an enabled response. */
    protected void enableUpgrade(int idx) throws Exception {
        if (!rollingUpgradeCommand(getTestIgniteInstanceName(idx), "enable"))
            throw new IllegalStateException("Rolling upgrade was not enabled");
    }

    /** Finalize rolling upgrade or rollback on an existing server. */
    protected void finalizeUpgrade(int idx) throws Exception {
        if (rollingUpgradeCommand(getTestIgniteInstanceName(idx), "finalize"))
            throw new IllegalStateException("Rolling upgrade remains enabled after finalization");
    }

    /** @return Whether rolling upgrade is enabled on the specified node. */
    protected boolean upgradeEnabled(int idx) throws Exception {
        return rollingUpgradeCommand(getTestIgniteInstanceName(idx), "status");
    }

    /** Create a runner with one topology observer. */
    protected RollingUpgradeWorkloadRunner workloadRunner(String observerNode, String threadPrefix, int threadCnt) {
        return new RollingUpgradeWorkloadRunner(
            () -> compatibilityTopologySnapshot(observerNode),
            threadPrefix,
            threadCnt
        );
    }

    /** Create a runner that can switch topology observers. */
    protected RollingUpgradeWorkloadRunner workloadRunner(Collection<String> observers, String threadPrefix, int threadCnt) {
        List<String> observerNames = new ArrayList<>(observers);

        if (observerNames.isEmpty())
            throw new IllegalArgumentException("At least one topology observer is required");

        return new RollingUpgradeWorkloadRunner(() -> compatibilityTopologySnapshot(observerNames), threadPrefix, threadCnt);
    }

    /** Per-node configuration serialized to the versioned child JVM. */
    private static class NodeConfiguration implements IgniteInClosure<IgniteConfiguration> {
        /** Test node index. */
        private final int nodeIdx;

        /** Stable node identity. */
        private final String consistentId;

        /** Client mode. */
        private final boolean client;

        /** Persistent default data region. */
        private final boolean persistence;

        /** Node work directory. */
        private final String workDir;

        /** Shared discovery addresses. */
        private final List<String> discoveryAddrs;

        /** Additional configuration closure. */
        private final IgniteInClosure<IgniteConfiguration> configure;

        /** */
        private NodeConfiguration(
            int nodeIdx,
            String consistentId,
            boolean client,
            boolean persistence,
            @Nullable String workDir,
            List<String> discoveryAddrs,
            @Nullable IgniteInClosure<IgniteConfiguration> configure
        ) {
            this.nodeIdx = nodeIdx;
            this.consistentId = consistentId;
            this.client = client;
            this.persistence = persistence;
            this.workDir = workDir;
            this.discoveryAddrs = discoveryAddrs;
            this.configure = configure;
        }

        /** {@inheritDoc} */
        @Override public void apply(IgniteConfiguration cfg) {
            cfg.setConsistentId(consistentId);
            cfg.setClientMode(client);
            cfg.setLocalHost("127.0.0.1");
            cfg.setDiscoverySpi(new TcpDiscoverySpi().setIpFinder(new TcpDiscoveryVmIpFinder()
                .setAddresses(discoveryAddrs)));
            cfg.setDataStorageConfiguration(new DataStorageConfiguration().setDefaultDataRegionConfiguration(
                new DataRegionConfiguration().setPersistenceEnabled(persistence)));
            cfg.setClientConnectorConfiguration(new ClientConnectorConfiguration()
                .setPort(ClientConnectorConfiguration.DFLT_PORT + nodeIdx).setPortRange(0));

            if (workDir != null)
                cfg.setWorkDirectory(workDir);

            // Exclude the compatibility module's auto-loaded provider, which otherwise disables validation.
            cfg.setPluginProviders(new RealValidationPlugin());

            if (configure != null)
                configure.apply(cfg);
        }
    }

    /** Prevent the test classpath's compatibility plugin from replacing the real validation processor. */
    private static class RealValidationPlugin extends TestCompatibilityPluginProvider {
        /** {@inheritDoc} */
        @Override public Object createComponent(PluginContext ctx, Class cls) {
            return null;
        }
    }
}
