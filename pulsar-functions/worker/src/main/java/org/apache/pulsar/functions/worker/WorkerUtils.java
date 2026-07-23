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
package org.apache.pulsar.functions.worker;

import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.metadata.impl.MetadataStoreFactoryImpl.removeIdentifierFromMetadataURL;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.file.Files;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.distributedlog.AppendOnlyStreamWriter;
import org.apache.distributedlog.DistributedLogConfiguration;
import org.apache.distributedlog.api.DistributedLogManager;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.distributedlog.exceptions.ZKException;
import org.apache.distributedlog.impl.metadata.BKDLConfig;
import org.apache.distributedlog.metadata.DLMetadata;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.internal.PropertiesUtils;
import org.apache.pulsar.common.conf.InternalConfigurationData;
import org.apache.pulsar.common.functions.WorkerInfo;
import org.apache.pulsar.common.policies.data.FunctionInstanceStatsDataImpl;
import org.apache.pulsar.common.policies.data.FunctionInstanceStatsImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.functions.proto.InstanceCommunication;
import org.apache.pulsar.functions.runtime.Runtime;
import org.apache.pulsar.functions.runtime.RuntimeSpawner;
import org.apache.pulsar.functions.utils.FunctionCommon;
import org.apache.pulsar.functions.worker.dlog.DLInputStream;
import org.apache.pulsar.functions.worker.dlog.DLOutputStream;
import org.apache.zookeeper.KeeperException.Code;

@Slf4j
public final class WorkerUtils {

    private WorkerUtils() {
    }

    public static void uploadFileToBookkeeper(String packagePath, File sourceFile, Namespace dlogNamespace) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void uploadToBookKeeper(Namespace dlogNamespace, InputStream uploadedInputStream, String destPkgPath) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void downloadFromBookkeeper(Namespace namespace, File outputFile, String packagePath) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void downloadFromBookkeeper(Namespace namespace, OutputStream outputStream, String packagePath) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void deleteFromBookkeeper(Namespace namespace, String packagePath) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static DistributedLogConfiguration getDlogConf(WorkerConfig workerConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static URI newDlogNamespaceURI(String zookeeperServers) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static URI initializeDlogNamespace(InternalConfigurationData internalConf) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static PulsarAdmin getPulsarAdminClient(String pulsarWebServiceUrl, String authPlugin, String authParams, String tlsTrustCertsFilePath, Boolean allowTlsInsecureConnection, Boolean enableTlsHostnameVerification, WorkerConfig workerConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static PulsarClient getPulsarClient(String pulsarServiceUrl, String authPlugin, String authParams, Boolean useTls, String tlsTrustCertsFilePath, Boolean allowTlsInsecureConnection, Boolean enableTlsHostnameVerificationEnable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static PulsarClient getPulsarClient(String pulsarServiceUrl, String authPlugin, String authParams, Boolean useTls, String tlsTrustCertsFilePath, Boolean allowTlsInsecureConnection, Boolean enableTlsHostnameVerificationEnable, WorkerConfig workerConfig) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static FunctionInstanceStatsImpl getFunctionInstanceStats(String fullyQualifiedInstanceName, FunctionRuntimeInfo functionRuntimeInfo, int instanceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static File dumpToTmpFile(final InputStream uploadedInputStream) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Reader<byte[]> createReader(ReaderBuilder readerBuilder, String readerName, String topic, MessageId startMessageId) throws PulsarClientException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Producer<byte[]> createExclusiveProducerWithRetry(PulsarClient client, String topic, String producerName, Supplier<Boolean> isLeader, int sleepInBetweenMs) throws NotLeaderAnymore {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static class NotLeaderAnymore extends Exception {
    }

    public static Supplier<Boolean> getIsStillLeaderSupplier(final MembershipManager membershipManager, final String workerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
