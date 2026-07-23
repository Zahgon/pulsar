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
package org.apache.pulsar.metadata.bookkeeper;

import static org.apache.commons.io.FileUtils.cleanDirectory;
import java.io.File;
import java.io.IOException;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.bookie.BookieImpl;
import org.apache.bookkeeper.bookie.Cookie;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.common.allocator.PoolingPolicy;
import org.apache.bookkeeper.common.component.ComponentStarter;
import org.apache.bookkeeper.common.component.Lifecycle;
import org.apache.bookkeeper.common.component.LifecycleComponent;
import org.apache.bookkeeper.common.component.LifecycleComponentStack;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.replication.AutoRecoveryMain;
import org.apache.bookkeeper.server.conf.BookieConfiguration;
import org.apache.bookkeeper.util.IOUtils;
import org.apache.commons.io.FileUtils;
import org.apache.pulsar.common.util.PortManager;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;

/**
 * A class runs several bookie servers for testing.
 */
@Slf4j
public class BKCluster implements AutoCloseable {

    private final BKClusterConf clusterConf;

    @Getter
    private final MetadataStoreExtended store;

    // BookKeeper related variables
    private final List<File> tmpDirs = new ArrayList<>();

    private final List<LifecycleComponentStack> bookieComponents = new ArrayList<>();

    @Getter
    private final List<ServerConfiguration> bsConfs = new ArrayList<>();

    protected final ServerConfiguration baseConf;

    protected final ClientConfiguration baseClientConf;

    private final List<Integer> lockedPorts = new ArrayList<>();

    private final AtomicBoolean closed = new AtomicBoolean(false);

    public static class BKClusterConf {

        private ServerConfiguration baseServerConfiguration;

        private String metadataServiceUri;

        private int numBookies = 1;

        private String dataDir;

        private int bkPort = 0;

        private boolean clearOldData;

        public BKClusterConf baseServerConfiguration(ServerConfiguration baseServerConfiguration) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public BKClusterConf metadataServiceUri(String metadataServiceUri) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public BKClusterConf numBookies(int numBookies) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public BKClusterConf dataDir(String dataDir) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public BKClusterConf bkPort(int bkPort) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public BKClusterConf clearOldData(boolean clearOldData) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public BKCluster build() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static BKClusterConf builder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private BKCluster(BKClusterConf bkClusterConf) throws Exception {
        this.clusterConf = bkClusterConf;
        this.baseConf = bkClusterConf.baseServerConfiguration != null ? bkClusterConf.baseServerConfiguration : newBaseServerConfiguration();
        this.baseClientConf = newBaseClientConfiguration();
        this.store = MetadataStoreExtended.create(clusterConf.metadataServiceUri, MetadataStoreConfig.builder().metadataStoreName(MetadataStoreConfig.METADATA_STORE).build());
        baseConf.setJournalRemovePagesFromCache(false);
        baseConf.setProperty(AbstractMetadataDriver.METADATA_STORE_INSTANCE, store);
        baseClientConf.setProperty(AbstractMetadataDriver.METADATA_STORE_INSTANCE, store);
        System.setProperty("bookkeeper.metadata.bookie.drivers", PulsarMetadataBookieDriver.class.getName());
        System.setProperty("bookkeeper.metadata.client.drivers", PulsarMetadataClientDriver.class.getName());
        startBKCluster(bkClusterConf.numBookies);
    }

    private final Map<BookieServer, AutoRecoveryMain> autoRecoveryProcesses = new HashMap<>();

    @Getter
    boolean isAutoRecoveryEnabled = false;

    @Override
    public void close() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private File createTempDir(String prefix, String suffix) throws IOException {
        File dir = IOUtils.createTempDir(prefix, suffix);
        tmpDirs.add(dir);
        return dir;
    }

    /**
     * Start cluster. Also, starts the auto recovery process for each bookie, if
     * isAutoRecoveryEnabled is true.
     *
     * @throws Exception
     */
    private void startBKCluster(int numBookies) throws Exception {
        PulsarRegistrationManager rm = new PulsarRegistrationManager(store, "/ledgers", baseConf);
        rm.initNewCluster();
        baseConf.setMetadataServiceUri("metadata-store:" + clusterConf.metadataServiceUri);
        baseClientConf.setMetadataServiceUri("metadata-store:" + clusterConf.metadataServiceUri);
        // Create Bookie Servers (B1, B2, B3)
        for (int i = 0; i < numBookies; i++) {
            startNewBookie(i);
        }
    }

    public BookKeeper newClient() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void stopBKCluster() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void cleanupTempDirs() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private ServerConfiguration newServerConfiguration(int index) throws Exception {
        File dataDir;
        if (clusterConf.dataDir != null) {
            if (index == 0) {
                dataDir = new File(clusterConf.dataDir);
            } else {
                dataDir = new File(clusterConf.dataDir + "/" + index);
            }
        } else {
            // Use temp dir and clean it up later
            dataDir = createTempDir("bookie", "test-" + index);
        }
        if (clusterConf.clearOldData && dataDir.exists()) {
            log.info("Wiping Bookie data directory at {}", dataDir.getAbsolutePath());
            cleanDirectory(dataDir);
        }
        int port;
        if (baseConf.isEnableLocalTransport() || !baseConf.getAllowEphemeralPorts() || clusterConf.bkPort == 0) {
            port = PortManager.nextLockedFreePort();
            lockedPorts.add(port);
        } else {
            // bk 4.15 cookie validation finds the same ip:port in case of port 0
            // and 2nd bookie's cookie validation fails
            port = clusterConf.bkPort;
        }
        File[] cookieDir = dataDir.listFiles((file) -> file.getName().equals("current"));
        if (cookieDir != null && cookieDir.length > 0) {
            String existBookieAddr = parseBookieAddressFromCookie(cookieDir[0]);
            if (existBookieAddr != null) {
                baseConf.setAdvertisedAddress(existBookieAddr.split(":")[0]);
                port = Integer.parseInt(existBookieAddr.split(":")[1]);
            }
        }
        return newServerConfiguration(port, dataDir, new File[] { dataDir });
    }

    private String parseBookieAddressFromCookie(File dir) throws IOException {
        Cookie cookie = Cookie.readFromDirectory(dir);
        Pattern pattern = Pattern.compile(".*bookieHost: \"(.*?)\".*", Pattern.DOTALL);
        Matcher m = pattern.matcher(cookie.toString());
        return m.find() ? m.group(1) : null;
    }

    private ClientConfiguration newClientConfiguration() {
        return new ClientConfiguration(baseConf);
    }

    private ServerConfiguration newServerConfiguration(int port, File journalDir, File[] ledgerDirs) {
        ServerConfiguration conf = new ServerConfiguration(baseConf);
        conf.setBookiePort(port);
        conf.setJournalDirName(journalDir.getPath());
        String[] ledgerDirNames = new String[ledgerDirs.length];
        for (int i = 0; i < ledgerDirs.length; i++) {
            ledgerDirNames[i] = ledgerDirs[i].getPath();
        }
        conf.setLedgerDirNames(ledgerDirNames);
        conf.setEnableTaskExecutionStats(true);
        conf.setAllocatorPoolingPolicy(PoolingPolicy.UnpooledHeap);
        return conf;
    }

    protected void stopAllBookies() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void stopAllBookies(boolean shutdownClient) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void startAllBookies() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int startNewBookie(int index) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected LifecycleComponentStack startBookie(ServerConfiguration conf) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void startAutoRecovery(BookieServer bserver, ServerConfiguration conf) throws Exception {
        if (isAutoRecoveryEnabled()) {
            AutoRecoveryMain autoRecoveryProcess = new AutoRecoveryMain(conf);
            autoRecoveryProcess.start();
            autoRecoveryProcesses.put(bserver, autoRecoveryProcess);
            log.debug("Starting Auditor Recovery for the bookie:" + bserver.getBookieId());
        }
    }

    private ServerConfiguration newBaseServerConfiguration() {
        ServerConfiguration confReturn = new ServerConfiguration();
        confReturn.setTLSEnabledProtocols("TLSv1.2,TLSv1.1");
        confReturn.setJournalFlushWhenQueueEmpty(true);
        confReturn.setJournalFormatVersionToWrite(5);
        confReturn.setAllowEphemeralPorts(true);
        confReturn.setJournalWriteData(false);
        confReturn.setProperty("journalPreAllocSizeMB", 1);
        confReturn.setBookiePort(clusterConf.bkPort);
        confReturn.setGcWaitTime(1000L);
        confReturn.setDiskUsageThreshold(0.999F);
        confReturn.setDiskUsageWarnThreshold(0.99F);
        confReturn.setAllocatorPoolingPolicy(PoolingPolicy.UnpooledHeap);
        confReturn.setProperty("dbStorage_writeCacheMaxSizeMb", 4);
        confReturn.setProperty("dbStorage_readAheadCacheMaxSizeMb", 4);
        setLoopbackInterfaceAndAllowLoopback(confReturn);
        return confReturn;
    }

    public static ClientConfiguration newBaseClientConfiguration() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static String getLoopbackInterfaceName() {
        try {
            Enumeration<NetworkInterface> nifs = NetworkInterface.getNetworkInterfaces();
            Iterator<NetworkInterface> var1 = Collections.list(nifs).iterator();
            while (var1.hasNext()) {
                NetworkInterface nif = var1.next();
                if (nif.isLoopback()) {
                    return nif.getName();
                }
            }
        } catch (SocketException var3) {
            log.warn("Exception while figuring out loopback interface. Will use null.", var3);
            return null;
        }
        log.warn("Unable to deduce loopback interface. Will use null");
        return null;
    }

    private static ServerConfiguration setLoopbackInterfaceAndAllowLoopback(ServerConfiguration serverConf) {
        serverConf.setListeningInterface(getLoopbackInterfaceName());
        serverConf.setAllowLoopback(true);
        return serverConf;
    }

    public boolean isClosed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
