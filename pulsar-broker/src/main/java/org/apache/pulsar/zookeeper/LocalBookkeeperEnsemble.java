/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * This file is derived from LocalBookkeeperEnsemble from Apache BookKeeper
 * http://bookkeeper.apache.org
 */
package org.apache.pulsar.zookeeper;

import static org.apache.bookkeeper.stream.protocol.ProtocolConstants.DEFAULT_STREAM_CONF;
import static org.apache.commons.io.FileUtils.cleanDirectory;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.apache.bookkeeper.bookie.BookieException;
import org.apache.bookkeeper.bookie.storage.ldb.DbLedgerStorage;
import org.apache.bookkeeper.clients.StorageClientBuilder;
import org.apache.bookkeeper.clients.admin.StorageAdminClient;
import org.apache.bookkeeper.clients.config.StorageClientSettings;
import org.apache.bookkeeper.clients.exceptions.NamespaceExistsException;
import org.apache.bookkeeper.clients.exceptions.NamespaceNotFoundException;
import org.apache.bookkeeper.common.allocator.PoolingPolicy;
import org.apache.bookkeeper.common.component.LifecycleComponent;
import org.apache.bookkeeper.common.component.LifecycleComponentStack;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.common.util.Backoff;
import org.apache.bookkeeper.common.util.Backoff.Jitter.Type;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.server.conf.BookieConfiguration;
import org.apache.bookkeeper.server.service.BookieService;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.stream.proto.NamespaceConfiguration;
import org.apache.bookkeeper.stream.proto.NamespaceProperties;
import org.apache.bookkeeper.stream.server.StreamStorageLifecycleComponent;
import org.apache.bookkeeper.stream.storage.api.cluster.ClusterInitializer;
import org.apache.bookkeeper.stream.storage.impl.cluster.ZkClusterInitializer;
import org.apache.commons.configuration2.CompositeConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.KeeperException.NoNodeException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.ZooDefs.Ids;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.server.DatadirCleanupManager;
import org.apache.zookeeper.server.NIOServerCnxnFactory;
import org.apache.zookeeper.server.ServerCnxn;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LocalBookkeeperEnsemble {

    protected static final Logger LOG = LoggerFactory.getLogger(LocalBookkeeperEnsemble.class);

    public static final int CONNECTION_TIMEOUT = 30000;

    int numberOfBookies;

    private final boolean clearOldData;

    private static class BasePortManager implements Supplier<Integer> {

        private int port;

        public BasePortManager(int basePort) {
            this.port = basePort;
        }

        @Override
        public synchronized Integer get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private final Supplier<Integer> portManager;

    public LocalBookkeeperEnsemble(int numberOfBookies, int zkPort, Supplier<Integer> portManager) {
        this(numberOfBookies, zkPort, 4181, null, null, true, null, portManager);
    }

    public LocalBookkeeperEnsemble(int numberOfBookies, int zkPort, int bkBasePort, String zkDataDirName, String bkDataDirName, boolean clearOldData) {
        this(numberOfBookies, zkPort, bkBasePort, 4181, zkDataDirName, bkDataDirName, clearOldData, null);
    }

    public LocalBookkeeperEnsemble(int numberOfBookies, int zkPort, int bkBasePort, String zkDataDirName, String bkDataDirName, boolean clearOldData, String advertisedAddress) {
        this(numberOfBookies, zkPort, bkBasePort, 4181, zkDataDirName, bkDataDirName, clearOldData, advertisedAddress);
    }

    public LocalBookkeeperEnsemble(int numberOfBookies, int zkPort, int bkBasePort, int streamStoragePort, String zkDataDirName, String bkDataDirName, boolean clearOldData, String advertisedAddress) {
        this(numberOfBookies, zkPort, streamStoragePort, zkDataDirName, bkDataDirName, clearOldData, advertisedAddress, bkBasePort != 0 ? new BasePortManager(bkBasePort) : () -> 0);
    }

    public LocalBookkeeperEnsemble(int numberOfBookies, int zkPort, int streamStoragePort, String zkDataDirName, String bkDataDirName, boolean clearOldData, String advertisedAddress, Supplier<Integer> portManager) {
        this.numberOfBookies = numberOfBookies;
        this.portManager = portManager;
        this.streamStoragePort = streamStoragePort;
        this.zkDataDirName = zkDataDirName;
        this.bkDataDirName = bkDataDirName;
        this.clearOldData = clearOldData;
        this.zkPort = zkPort;
        this.advertisedAddress = null == advertisedAddress ? "127.0.0.1" : advertisedAddress;
        LOG.info("Running {} bookie(s) and advertised them at {}.", this.numberOfBookies, this.advertisedAddress);
    }

    private String hostPort;

    private final String advertisedAddress;

    private int zkPort;

    NIOServerCnxnFactory serverFactory;

    ZooKeeperServer zks;

    DatadirCleanupManager zkDataCleanupManager;

    ZooKeeper zkc;

    static int zkSessionTimeOut = 5000;

    String zkDataDirName;

    // BookKeeper variables
    String bkDataDirName;

    LifecycleComponentStack[] bookieComponents;

    ServerConfiguration[] bsConfs;

    // Stream/Table Storage
    StreamStorageLifecycleComponent streamStorage;

    int streamStoragePort;

    // directories created by this instance
    // it is safe to drop them on stop
    List<File> temporaryDirectories = new ArrayList<>();

    private File createTempDirectory(String seed) throws IOException {
        File res = Files.createTempDirectory(seed).toFile();
        temporaryDirectories.add(res);
        return res;
    }

    private void runZookeeper(int maxCC) throws IOException {
        // create a ZooKeeper server(dataDir, dataLogDir, port)
        LOG.info("Starting ZK server");
        // ServerStats.registerAsConcrete();
        // ClientBase.setupTestEnv();
        File zkDataDir = isNotBlank(zkDataDirName) ? Files.createDirectories(Paths.get(zkDataDirName)).toFile() : createTempDirectory("zktest");
        if (this.clearOldData) {
            LOG.info("Wiping Zookeeper data directory at {}", zkDataDir.getAbsolutePath());
            cleanDirectory(zkDataDir);
        }
        try {
            // Allow all commands on ZK control port
            System.setProperty("zookeeper.4lw.commands.whitelist", "*");
            zks = new ZooKeeperServer(zkDataDir, zkDataDir, ZooKeeperServer.DEFAULT_TICK_TIME);
            serverFactory = new NIOServerCnxnFactory();
            serverFactory.configure(new InetSocketAddress(zkPort), maxCC);
            serverFactory.startup(zks);
            zkDataCleanupManager = new DatadirCleanupManager(zkDataDir, zkDataDir, 3, 1);
            zkDataCleanupManager.start();
        } catch (Exception e) {
            LOG.error("Exception while instantiating ZooKeeper", e);
            if (serverFactory != null) {
                serverFactory.shutdown();
            }
            throw new IOException(e);
        }
        this.zkPort = serverFactory.getLocalPort();
        this.hostPort = "127.0.0.1:" + zkPort;
        boolean b = waitForServerUp(hostPort, CONNECTION_TIMEOUT);
        LOG.info("ZooKeeper server up: {}", b);
        LOG.debug("Local ZK started (port: {}, data_directory: {})", zkPort, zkDataDir.getAbsolutePath());
    }

    public void disconnectZookeeper(ZooKeeper zooKeeper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ServerCnxn getZookeeperServerConnection(ZooKeeper zooKeeper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void initializeZookeper() throws IOException {
        LOG.info("Instantiate ZK Client");
        // initialize the zk client with values
        try {
            ZKConnectionWatcher zkConnectionWatcher = new ZKConnectionWatcher();
            zkc = new ZooKeeper(hostPort, zkSessionTimeOut, zkConnectionWatcher);
            zkConnectionWatcher.waitForConnection();
            if (zkc.exists("/ledgers", false) == null) {
                zkc.create("/ledgers", new byte[0], Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
            if (zkc.exists("/ledgers/available", false) == null) {
                zkc.create("/ledgers/available", new byte[0], Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
            if (zkc.exists("/ledgers/available/readonly", false) == null) {
                zkc.create("/ledgers/available/readonly", new byte[0], Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
            if (zkc.exists("/bookies", false) == null) {
                zkc.create("/bookies", "{}".getBytes(), Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
            // No need to create an entry for each requested bookie anymore as the
            // BookieServers will register themselves with ZooKeeper on startup.
        } catch (KeeperException e) {
            LOG.error("Exception while creating znodes", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.error("Interrupted while creating znodes", e);
        }
    }

    private void runBookies(ServerConfiguration baseConf) throws Exception {
        LOG.info("Starting Bookie(s)");
        // Create Bookie Servers (B1, B2, B3)
        bookieComponents = new LifecycleComponentStack[numberOfBookies];
        bsConfs = new ServerConfiguration[numberOfBookies];
        for (int i = 0; i < numberOfBookies; i++) {
            File bkDataDir = isNotBlank(bkDataDirName) ? Files.createDirectories(Paths.get(bkDataDirName + i)).toFile() : createTempDirectory("bk" + i + "test");
            if (this.clearOldData) {
                LOG.info("Wiping Bookie data directory at {}", bkDataDir.getAbsolutePath());
                cleanDirectory(bkDataDir);
            }
            int bookiePort = portManager.get();
            String bookieId = "bk" + i + "test";
            // Ensure registration Z-nodes are cleared when standalone service is restarted ungracefully
            deleteBookieRegistrationZnode(String.format("/ledgers/available/%s:%d", baseConf.getAdvertisedAddress(), bookiePort));
            deleteBookieRegistrationZnode(String.format("/ledgers/available/%s", bookieId));
            bsConfs[i] = new ServerConfiguration(baseConf);
            // override settings
            bsConfs[i].setBookiePort(bookiePort);
            bsConfs[i].setBookieId(bookieId);
            String zkServers = "127.0.0.1:" + zkPort;
            String metadataServiceUriStr = "zk://" + zkServers + "/ledgers";
            // zookeeper servers
            bsConfs[i].setProperty("metadataServiceUri", metadataServiceUriStr);
            bsConfs[i].setJournalDirName(bkDataDir.getPath());
            bsConfs[i].setLedgerDirNames(new String[] { bkDataDir.getPath() });
            bsConfs[i].setAllocatorPoolingPolicy(PoolingPolicy.UnpooledHeap);
            bsConfs[i].setAllowEphemeralPorts(true);
            startBK(i);
        }
    }

    private void deleteBookieRegistrationZnode(String registrationZnode) throws InterruptedException, KeeperException {
        if (zkc.exists(registrationZnode, null) != null) {
            try {
                zkc.delete(registrationZnode, -1);
            } catch (NoNodeException nne) {
                // Ignore if z-node was just expired
            }
        }
    }

    public void runStreamStorage(CompositeConfiguration conf) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void start(boolean enableStreamStorage) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void start() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startStandalone() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startStandalone(ServerConfiguration conf, boolean enableStreamStorage) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void stopBK(int i) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void stopBK() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startBK(int i) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void startBK() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void stop() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /* Watching SyncConnected event from ZooKeeper */
    public static class ZKConnectionWatcher implements Watcher {

        private final CountDownLatch clientConnectLatch = new CountDownLatch(1);

        @Override
        public void process(WatchedEvent event) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        // Waiting for the SyncConnected event from the ZooKeeper server
        public void waitForConnection() throws IOException {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static boolean waitForServerUp(String hp, long timeout) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ZooKeeper getZkClient() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ZooKeeperServer getZkServer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BookieServer[] getBookies() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getZookeeperPort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
