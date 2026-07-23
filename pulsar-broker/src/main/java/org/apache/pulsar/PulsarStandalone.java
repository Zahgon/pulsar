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
package org.apache.pulsar;

import static org.apache.commons.io.FileUtils.cleanDirectory;
import static org.apache.pulsar.common.naming.NamespaceName.SYSTEM_NAMESPACE;
import static org.apache.pulsar.common.naming.SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;
import io.netty.util.internal.PlatformDependent;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.common.util.ShutdownUtil;
import org.apache.pulsar.functions.instance.state.PulsarMetadataStateStoreProviderImpl;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.functions.worker.WorkerService;
import org.apache.pulsar.functions.worker.service.WorkerServiceLoader;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.bookkeeper.BKCluster;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.packages.management.storage.filesystem.FileSystemPackagesStorageProvider;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ScopeType;

@Slf4j
@Command(name = "standalone", showDefaultValues = true, scope = ScopeType.INHERIT)
public class PulsarStandalone implements AutoCloseable {

    private static final String PULSAR_STANDALONE_USE_ZOOKEEPER = "PULSAR_STANDALONE_USE_ZOOKEEPER";

    PulsarService broker;

    // This is used in compatibility mode
    LocalBookkeeperEnsemble bkEnsemble;

    // This is used from Pulsar 2.11 on, with new default settings
    BKCluster bkCluster;

    MetadataStoreExtended metadataStore;

    ServiceConfiguration config;

    WorkerService fnWorkerService;

    WorkerConfig workerConfig;

    public void setBroker(PulsarService broker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBkEnsemble(LocalBookkeeperEnsemble bkEnsemble) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBkPort(int bkPort) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBkDir(String bkDir) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setAdvertisedAddress(String advertisedAddress) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setConfig(ServiceConfiguration config) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setFnWorkerService(WorkerService fnWorkerService) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setConfigFile(String configFile) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setWipeData(boolean wipeData) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNumOfBk(int numOfBk) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setZkPort(int zkPort) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setZkDir(String zkDir) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNoBroker(boolean noBroker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setOnlyBroker(boolean onlyBroker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNoFunctionsWorker(boolean noFunctionsWorker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setFnWorkerConfigFile(String fnWorkerConfigFile) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setNoStreamStorage(boolean noStreamStorage) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setStreamStoragePort(int streamStoragePort) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setHelp(boolean help) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ServiceConfiguration getConfig() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getConfigFile() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isWipeData() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getNumOfBk() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getZkPort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getBkPort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getZkDir() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getBkDir() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isNoBroker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isOnlyBroker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isNoFunctionsWorker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getFnWorkerConfigFile() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isNoStreamStorage() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getStreamStoragePort() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getAdvertisedAddress() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isHelp() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Option(names = { "-c", "--config" }, description = "Configuration file path")
    private String configFile;

    @Option(names = { "--wipe-data" }, description = "Clean up previous ZK/BK data")
    private boolean wipeData = false;

    @Option(names = { "--num-bookies" }, description = "Number of local Bookies")
    private int numOfBk = 1;

    @Option(names = { "--metadata-dir" }, description = "Directory for storing metadata")
    private String metadataDir = "data/metadata";

    @Option(names = { "--metadata-url" }, description = "Metadata store url")
    private String metadataStoreUrl = "";

    @Option(names = { "--zookeeper-port" }, description = "Local zookeeper's port", hidden = true)
    private int zkPort = 2181;

    @Option(names = { "--bookkeeper-port" }, description = "Local bookies base port")
    private int bkPort = 3181;

    @Option(names = { "--zookeeper-dir" }, description = "Local zooKeeper's data directory", hidden = true)
    private String zkDir = "data/standalone/zookeeper";

    @Option(names = { "--bookkeeper-dir" }, description = "Local bookies base data directory")
    private String bkDir = "data/standalone/bookkeeper";

    @Option(names = { "--no-broker" }, description = "Only start ZK and BK services, no broker")
    private boolean noBroker = false;

    @Option(names = { "--only-broker" }, description = "Only start Pulsar broker service (no ZK, BK)")
    private boolean onlyBroker = false;

    @Option(names = { "-nfw", "--no-functions-worker" }, description = "Run functions worker with Broker")
    private boolean noFunctionsWorker = false;

    @Option(names = { "-fwc", "--functions-worker-conf" }, description = "Configuration file for Functions Worker")
    private String fnWorkerConfigFile = "conf/functions_worker.yml";

    @Option(names = { "-nss", "--no-stream-storage" }, description = "Disable stream storage")
    private boolean noStreamStorage = false;

    @Option(names = { "--stream-storage-port" }, description = "Local bookies stream storage port")
    private int streamStoragePort = 4181;

    @Option(names = { "-a", "--advertised-address" }, description = "Standalone broker advertised address")
    private String advertisedAddress = null;

    @Option(names = { "-h", "--help" }, description = "Show this help message")
    private boolean help = false;

    private boolean usingNewDefaultsPIP117;

    public void start() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void createNameSpace(String cluster, String publicTenant, NamespaceName ns) throws Exception {
        PulsarAdmin admin = broker.getAdminClient();
        try {
            final List<String> clusters = admin.clusters().getClusters();
            if (!clusters.contains(cluster)) {
                admin.clusters().createCluster(cluster, ClusterData.builder().serviceUrl(broker.getWebServiceAddress()).serviceUrlTls(broker.getWebServiceAddressTls()).brokerServiceUrl(broker.getBrokerServiceUrl()).brokerServiceUrlTls(broker.getBrokerServiceUrlTls()).build());
            }
            final List<String> tenants = admin.tenants().getTenants();
            if (!tenants.contains(publicTenant)) {
                admin.tenants().createTenant(publicTenant, TenantInfo.builder().adminRoles(Sets.newHashSet(config.getSuperUserRoles())).allowedClusters(Sets.newHashSet(cluster)).build());
            }
            final List<String> namespaces = admin.namespaces().getNamespaces(publicTenant);
            if (!namespaces.contains(ns.toString())) {
                admin.namespaces().createNamespace(ns.toString(), config.getDefaultNumberOfNamespaceBundles());
            }
        } catch (PulsarAdminException e) {
            log.error("Failed to create namespace {} on cluster {} and tenant {}", ns, cluster, publicTenant, e);
        }
    }

    public static PulsarStandaloneBuilder builder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void close() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @VisibleForTesting
    void startBookieWithMetadataStore() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void startBookieWithZookeeper() throws Exception {
        log.info("Starting BK & ZK cluster");
        ServerConfiguration bkServerConf = new ServerConfiguration();
        bkServerConf.loadConf(new File(configFile).toURI().toURL());
        calculateCacheSize(bkServerConf);
        // Start LocalBookKeeper
        bkEnsemble = new LocalBookkeeperEnsemble(this.getNumOfBk(), this.getZkPort(), this.getBkPort(), this.getStreamStoragePort(), this.getZkDir(), this.getBkDir(), this.isWipeData(), "127.0.0.1");
        bkEnsemble.startStandalone(bkServerConf, !this.isNoStreamStorage());
        config.setMetadataStoreUrl("zk:127.0.0.1:" + zkPort);
    }

    private void calculateCacheSize(ServerConfiguration bkServerConf) {
        String writeCacheMaxSizeMb = "dbStorage_writeCacheMaxSizeMb";
        String readAheadCacheMaxSizeMb = "dbStorage_readAheadCacheMaxSizeMb";
        Object writeCache = bkServerConf.getProperty(writeCacheMaxSizeMb);
        Object readCache = bkServerConf.getProperty(readAheadCacheMaxSizeMb);
        // we need to add one broker and one zk (if needed) to calculate the default cache
        int instanceCount = usingNewDefaultsPIP117 ? (1 + numOfBk) : (2 + numOfBk);
        long defaultCacheMB = PlatformDependent.maxDirectMemory() / (1024 * 1024) / instanceCount / 4;
        if (writeCache == null || writeCache.equals("")) {
            bkServerConf.setProperty(writeCacheMaxSizeMb, defaultCacheMB);
        }
        if (readCache == null || readCache.equals("")) {
            bkServerConf.setProperty(readAheadCacheMaxSizeMb, defaultCacheMB);
        }
    }

    private static void processTerminator(int exitCode) {
        log.info("Halting standalone process with code {}", exitCode);
        ShutdownUtil.triggerImmediateForcefulShutdown(exitCode);
    }

    public String getBrokerServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getWebServiceUrl() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
