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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.ignite.Ignite;
import org.apache.ignite.Ignition;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.testframework.junits.CompatibilityTestsFacade;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityNodeRunner;
import org.apache.ignite.compatibility.testframework.util.CompatibilityTestsUtils;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.processors.cache.CacheGroupContext;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionsExchangeFuture;
import org.apache.ignite.internal.util.GridJavaProcess;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteProductVersion;

/** Child runner for rolling-upgrade scenarios. */
public class RollingUpgradeNodeRunner extends IgniteCompatibilityNodeRunner {
    /** Time after which a slow node startup prints diagnostics. */
    private static final long STARTUP_DIAGNOSTIC_DELAY_MS = 29_000L;

    /** Control-command executor. */
    private static final ExecutorService CONTROL_EXECUTOR = new ThreadPoolExecutor(
        2,
        2,
        0,
        TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(32),
        runnable -> {
            Thread thread = new Thread(runnable, "ru-node-control");

            thread.setDaemon(true);

            return thread;
        },
        new ThreadPoolExecutor.AbortPolicy()
    );

    /** Start an Ignite child process and its control listener. */
    public static void main(String[] args) throws Exception {
        try {
            X.println(GridJavaProcess.PID_MSG_PREFIX + U.jvmPid());
            X.println("Starting Ignite Node... Args=" + Arrays.toString(args));

            if (args.length < 5)
                throw new IllegalArgumentException("At least five compatibility node arguments are required");

            startParentPipeWatcher();

            Thread watchdog = delayedDumpClasspath();

            IgniteConfiguration cfg = CompatibilityTestsFacade.getConfiguration();

            IgniteInClosure<IgniteConfiguration> cfgClo = readClosureFromFileAndDelete(args[0]);

            cfgClo.apply(cfg);

            UUID nodeId = UUID.fromString(args[2]);
            UUID syncNodeId = UUID.fromString(args[3]);

            IgniteProductVersion expVer = IgniteProductVersion.fromString(args[4]);

            cfg.setIgniteInstanceName(args[1]);
            cfg.setNodeId(nodeId);

            ignite = Ignition.start(cfg);

            assert ignite.cluster().node(syncNodeId) != null : "Node has not joined [id=" + nodeId + ']';
            assert ignite.cluster().localNode().version().compareToIgnoreTimestamp(expVer) == 0
                : "Node is of unexpected version [actual=" + ignite.cluster().localNode().version()
                    + ", expected=" + expVer + ']';

            if (args.length == 6) {
                IgniteInClosure<Ignite> postStart = readClosureFromFileAndDelete(args[5]);

                postStart.apply(ignite);
            }

            X.println(IgniteCompatibilityAbstractTest.SYNCHRONIZATION_LOG_MESSAGE + nodeId);

            watchdog.interrupt();
        }
        catch (Throwable e) {
            e.printStackTrace();

            if (ignite != null) {
                try {
                    Ignition.stop(ignite.name(), true);
                }
                catch (Throwable stopErr) {
                    e.addSuppressed(stopErr);
                }
            }

            throw e;
        }
    }

    /** Print the child stack and classpath if startup does not finish promptly. */
    private static Thread delayedDumpClasspath() {
        Thread mainThread = Thread.currentThread();
        Thread watchdog = new Thread(
            () -> {
                try {
                    Thread.sleep(STARTUP_DIAGNOSTIC_DELAY_MS);
                }
                catch (InterruptedException ignored) {
                    return;
                }

                X.println("Ignite startup or configuration is taking longer than expected:");

                for (StackTraceElement element : mainThread.getStackTrace())
                    X.println("\t" + element);

                X.println("\nChild classpath:");

                for (URL url : CompatibilityTestsUtils.classLoaderUrls(RollingUpgradeNodeRunner.class.getClassLoader()))
                    X.println("Classpath url: [" + url.getPath() + ']');
            },
            "ru-startup-watchdog"
        );

        watchdog.setDaemon(true);
        watchdog.start();

        return watchdog;
    }

    /** Read parent commands. */
    private static void startParentPipeWatcher() {
        Thread thread = new Thread(
            () -> {
                try {
                    BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
                    String line;

                    while ((line = in.readLine()) != null) {
                        if (line.equals("STOP true") || line.equals("STOP false")) {
                            try {
                                if (!Ignition.stop(ignite.name(), Boolean.parseBoolean(line.substring(5))))
                                    throw new IllegalStateException("Failed to stop compatibility node");
                            }
                            catch (Throwable e) {
                                e.printStackTrace();

                                System.exit(1);
                            }

                            System.exit(0);
                        }

                        if (line.startsWith("RU ")) {
                            String cmd = line;

                            try {
                                CONTROL_EXECUTOR.execute(() -> runControlCommand(cmd));
                            }
                            catch (RuntimeException e) {
                                String[] args = cmd.split(" ");

                                if (args.length == 3)
                                    X.println("[Compatibility] RU " + args[1] + " ERROR " + e);
                            }
                        }
                    }
                }
                catch (IOException e) {
                    X.println("Failed to read parent stdin pipe, stopping compatibility node: " + e);
                }

                X.println("Parent JVM stdin pipe is closed, stopping compatibility node");

                try {
                    if (ignite != null)
                        Ignition.stop(ignite.name(), true);
                }
                catch (Throwable e) {
                    X.println("Failed to stop compatibility node after parent pipe closure: " + e);
                }
                finally {
                    System.exit(0);
                }
            },
            "ru-parent-pipe-watcher"
        );

        thread.setDaemon(true);
        thread.start();
    }

    /** Execute a control request. */
    private static void runControlCommand(String line) {
        String[] args = line.split(" ");

        if (args.length != 3)
            return;

        try {
            if ("topology".equals(args[2])) {
                X.println("[Compatibility] RU " + args[1] + " OK " + topology());

                return;
            }

            if ("ready".equals(args[2])) {
                X.println("[Compatibility] RU " + args[1] + " OK " + ready());

                return;
            }

            Object ctx = ignite.getClass().getMethod("context").invoke(ignite);
            Object proc = ctx.getClass().getMethod("rollingUpgrade").invoke(ctx);

            if (proc == null || !proc.getClass().getName().equals(
                "org.apache.ignite.internal.processors.rollingupgrade.RollingUpgradeProcessor"))
                throw new IllegalStateException("Real rolling-upgrade processor is unavailable");

            switch (args[2]) {
                case "enable":
                    proc.getClass().getMethod("enableVersionUpgrade").invoke(proc);
                    break;

                case "finalize":
                    proc.getClass().getMethod("finalizeClusterVersion").invoke(proc);
                    break;

                case "status":
                    break;

                default:
                    throw new IllegalArgumentException("Unknown rolling-upgrade command: " + args[2]);
            }

            X.println("[Compatibility] RU " + args[1] + " OK "
                + proc.getClass().getMethod("isVersionUpgradeEnabled").invoke(proc));
        }
        catch (Throwable e) {
            e.printStackTrace();

            X.println("[Compatibility] RU " + args[1] + " ERROR " + e);
        }
    }

    /** Serialize the current topology. */
    private static String topology() {
        long topVer = ignite.cluster().topologyVersion();

        List<String> entries = new ArrayList<>();

        for (ClusterNode node : ignite.cluster().nodes()) {
            IgniteProductVersion ver = node.version();

            String consistentId = Base64.getUrlEncoder().withoutPadding().encodeToString(
                String.valueOf(node.consistentId()).getBytes(StandardCharsets.UTF_8));

            entries.add(
                node.id() + "," + consistentId + "," + node.isClient() + "," + ver.major() + "."
                    + ver.minor() + "." + ver.maintenance()
            );
        }

        Collections.sort(entries);

        if (topVer != ignite.cluster().topologyVersion())
            throw new IllegalStateException("Topology changed while taking a snapshot");

        return topVer + ";" + String.join(";", entries);
    }

    /** Check exchange and local rebalance completion. */
    private static boolean ready() throws Exception {
        IgniteEx node = (IgniteEx)ignite;

        GridDhtPartitionsExchangeFuture exchange = node.context().cache().context().exchange().lastTopologyFuture();

        if (exchange == null || !exchange.isDone()
            || exchange.topologyVersion().topologyVersion() < ignite.cluster().topologyVersion())
            return false;

        exchange.get();

        for (CacheGroupContext grp : node.context().cache().cacheGroups()) {
            IgniteInternalFuture<Boolean> fut = grp.preloader().rebalanceFuture();

            if (!fut.isDone() || !Boolean.TRUE.equals(fut.get()))
                return false;
        }

        return true;
    }
}
