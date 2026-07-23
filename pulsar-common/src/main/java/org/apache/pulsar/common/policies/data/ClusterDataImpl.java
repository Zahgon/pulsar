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
package org.apache.pulsar.common.policies.data;

import io.swagger.annotations.ApiModel;
import io.swagger.annotations.ApiModelProperty;
import java.util.LinkedHashSet;
import java.util.Objects;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.ProxyProtocol;
import org.apache.pulsar.common.util.DefaultPulsarSslFactory;
import org.apache.pulsar.common.util.URIPreconditions;

/**
 * The configuration data for a cluster.
 */
@ApiModel(value = "ClusterData", description = "The configuration data for a cluster")
@Data
@AllArgsConstructor
@NoArgsConstructor
@Slf4j
public final class ClusterDataImpl implements ClusterData, Cloneable {

    @ApiModelProperty(name = "serviceUrl", value = "The HTTP rest service URL (for admin operations)", example = "http://pulsar.example.com:8080")
    private String serviceUrl;

    @ApiModelProperty(name = "serviceUrlTls", value = "The HTTPS rest service URL (for admin operations)", example = "https://pulsar.example.com:8443")
    private String serviceUrlTls;

    @ApiModelProperty(name = "brokerServiceUrl", value = "The broker service url (for produce and consume operations)", example = "pulsar://pulsar.example.com:6650")
    private String brokerServiceUrl;

    @ApiModelProperty(name = "brokerServiceUrlTls", value = "The secured broker service url (for produce and consume operations)", example = "pulsar+ssl://pulsar.example.com:6651")
    private String brokerServiceUrlTls;

    @ApiModelProperty(name = "proxyServiceUrl", value = "Proxy-service url when client would like to connect to broker via proxy.", example = "pulsar+ssl://ats-proxy.example.com:4443 or " + "pulsar://ats-proxy.example.com:4080")
    private String proxyServiceUrl;

    @ApiModelProperty(name = "authenticationPlugin", value = "Authentication plugin when client would like to connect to cluster.", example = "org.apache.pulsar.client.impl.auth.AuthenticationToken")
    private String authenticationPlugin;

    @ApiModelProperty(name = "authenticationParameters", value = "Authentication parameters when client would like to connect to cluster.")
    private String authenticationParameters;

    @ApiModelProperty(name = "proxyProtocol", value = "protocol to decide type of proxy routing eg: SNI-routing", example = "SNI")
    private ProxyProtocol proxyProtocol;

    // For given Cluster1(us-west1, us-east1) and Cluster2(us-west2, us-east2)
    // Peer: [us-west1 -> us-west2] and [us-east1 -> us-east2]
    @ApiModelProperty(name = "peerClusterNames", value = "A set of peer cluster names")
    private LinkedHashSet<String> peerClusterNames;

    @ApiModelProperty(name = "brokerClientTlsEnabled", value = "Enable TLS when talking with other brokers in the same cluster (admin operation)" + " or different clusters (replication)")
    private boolean brokerClientTlsEnabled;

    @ApiModelProperty(name = "tlsAllowInsecureConnection", value = "Allow TLS connections to servers whose certificate cannot" + " be verified to have been signed by a trusted certificate" + " authority.")
    private boolean tlsAllowInsecureConnection;

    @ApiModelProperty(name = "brokerClientTlsEnabledWithKeyStore", value = "Whether internal client use KeyStore type to authenticate with other Pulsar brokers")
    private boolean brokerClientTlsEnabledWithKeyStore;

    @ApiModelProperty(name = "brokerClientTlsTrustStoreType", value = "TLS TrustStore type configuration for internal client: JKS, PKCS12" + " used by the internal client to authenticate with Pulsar brokers", example = "JKS")
    private String brokerClientTlsTrustStoreType;

    @ApiModelProperty(name = "brokerClientTlsTrustStore", value = "TLS TrustStore path for internal client" + " used by the internal client to authenticate with Pulsar brokers")
    private String brokerClientTlsTrustStore;

    @ApiModelProperty(name = "brokerClientTlsTrustStorePassword", value = "TLS TrustStore password for internal client" + " used by the internal client to authenticate with Pulsar brokers")
    private String brokerClientTlsTrustStorePassword;

    @ApiModelProperty(name = "brokerClientTlsKeyStoreType", value = "TLS KeyStore type configuration for internal client: JKS, PKCS12," + " used by the internal client to authenticate with Pulsar brokers")
    private String brokerClientTlsKeyStoreType;

    @ApiModelProperty(name = "brokerClientTlsKeyStore", value = "TLS KeyStore path for internal client, " + " used by the internal client to authenticate with Pulsar brokers")
    private String brokerClientTlsKeyStore;

    @ApiModelProperty(name = "brokerClientTlsKeyStorePassword", value = "TLS KeyStore password for internal client, " + " used by the internal client to authenticate with Pulsar brokers")
    private String brokerClientTlsKeyStorePassword;

    @ApiModelProperty(name = "brokerClientTrustCertsFilePath", value = "Path for the trusted TLS certificate file for outgoing connection to a server (broker)")
    private String brokerClientTrustCertsFilePath;

    @ApiModelProperty(name = "brokerClientKeyFilePath", value = "TLS private key file for internal client, " + "used by the internal client to authenticate with Pulsar brokers")
    private String brokerClientKeyFilePath;

    @ApiModelProperty(name = "brokerClientCertificateFilePath", value = "TLS certificate file for internal client, " + "used by the internal client to authenticate with Pulsar brokers")
    private String brokerClientCertificateFilePath;

    @ApiModelProperty(name = "brokerClientSslFactoryPlugin", value = "SSL Factory plugin used by internal client to generate the SSL Context and Engine")
    private String brokerClientSslFactoryPlugin;

    @ApiModelProperty(name = "brokerClientSslFactoryPluginParams", value = "Parameters used by the internal client's SSL factory plugin to generate the SSL Context and Engine")
    private String brokerClientSslFactoryPluginParams;

    @ApiModelProperty(name = "listenerName", value = "listenerName when client would like to connect to cluster", example = "")
    private String listenerName;

    public static ClusterDataImplBuilder builder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public ClusterDataImplBuilder clone() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Data
    public static class ClusterDataImplBuilder implements ClusterData.Builder {

        private String serviceUrl;

        private String serviceUrlTls;

        private String brokerServiceUrl;

        private String brokerServiceUrlTls;

        private String proxyServiceUrl;

        private String authenticationPlugin;

        private String authenticationParameters;

        private ProxyProtocol proxyProtocol;

        private LinkedHashSet<String> peerClusterNames;

        private boolean brokerClientTlsEnabled = false;

        private boolean tlsAllowInsecureConnection = false;

        private boolean brokerClientTlsEnabledWithKeyStore = false;

        private String brokerClientTlsTrustStoreType = "JKS";

        private String brokerClientTlsTrustStore;

        private String brokerClientTlsTrustStorePassword;

        private String brokerClientTlsKeyStoreType = "JKS";

        private String brokerClientTlsKeyStore;

        private String brokerClientTlsKeyStorePassword;

        private String brokerClientCertificateFilePath;

        private String brokerClientKeyFilePath;

        private String brokerClientTrustCertsFilePath;

        private String brokerClientSslFactoryPlugin = DefaultPulsarSslFactory.class.getName();

        private String brokerClientSslFactoryPluginParams;

        private String listenerName;

        ClusterDataImplBuilder() {
        }

        public ClusterDataImplBuilder serviceUrl(String serviceUrl) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder serviceUrlTls(String serviceUrlTls) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder brokerServiceUrl(String brokerServiceUrl) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder brokerServiceUrlTls(String brokerServiceUrlTls) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder proxyServiceUrl(String proxyServiceUrl) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder authenticationPlugin(String authenticationPlugin) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder authenticationParameters(String authenticationParameters) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder proxyProtocol(ProxyProtocol proxyProtocol) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder peerClusterNames(LinkedHashSet<String> peerClusterNames) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder brokerClientTlsEnabled(boolean brokerClientTlsEnabled) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder tlsAllowInsecureConnection(boolean tlsAllowInsecureConnection) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder brokerClientTlsEnabledWithKeyStore(boolean brokerClientTlsEnabledWithKeyStore) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder brokerClientTlsTrustStoreType(String brokerClientTlsTrustStoreType) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder brokerClientTlsTrustStore(String brokerClientTlsTrustStore) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder brokerClientTlsTrustStorePassword(String brokerClientTlsTrustStorePassword) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ClusterDataImplBuilder brokerClientTlsKeyStoreType(String keyStoreType) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ClusterDataImplBuilder brokerClientTlsKeyStorePassword(String keyStorePassword) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ClusterDataImplBuilder brokerClientTlsKeyStore(String keyStore) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder brokerClientTrustCertsFilePath(String brokerClientTrustCertsFilePath) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ClusterDataImplBuilder brokerClientCertificateFilePath(String certificateFilePath) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ClusterDataImplBuilder brokerClientKeyFilePath(String keyFilePath) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ClusterDataImplBuilder brokerClientSslFactoryPlugin(String sslFactoryPlugin) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public ClusterDataImplBuilder brokerClientSslFactoryPluginParams(String sslFactoryPluginParams) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImplBuilder listenerName(String listenerName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public ClusterDataImpl build() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public void checkPropertiesIfPresent() throws IllegalArgumentException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void warnIfUrlIsNotPresent() {
        if (StringUtils.isEmpty(getServiceUrl()) && StringUtils.isEmpty(getServiceUrlTls())) {
            log.warn("Service url not found, " + "please provide either service url, example: http://pulsar.example.com:8080 " + "or service tls url, example: https://pulsar.example.com:8443");
        }
        if (StringUtils.isEmpty(getBrokerServiceUrl()) && StringUtils.isEmpty(getBrokerServiceUrlTls())) {
            log.warn("Broker service url not found, " + "please provide either broker service url, example: pulsar://pulsar.example.com:6650 " + "or broker service tls url, example: pulsar+ssl://pulsar.example.com:6651.");
        }
    }
}
