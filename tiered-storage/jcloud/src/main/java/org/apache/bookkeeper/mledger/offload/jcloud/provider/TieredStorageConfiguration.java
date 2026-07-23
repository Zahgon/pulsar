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
package org.apache.bookkeeper.mledger.offload.jcloud.provider;

import static org.apache.bookkeeper.mledger.offload.jcloud.provider.JCloudBlobStoreProvider.AWS_S3;
import static org.apache.bookkeeper.mledger.offload.jcloud.provider.JCloudBlobStoreProvider.GOOGLE_CLOUD_STORAGE;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.jclouds.Constants;
import org.jclouds.aws.s3.AWSS3ProviderMetadata;
import org.jclouds.blobstore.BlobStore;
import org.jclouds.domain.Credentials;
import org.jclouds.googlecloudstorage.GoogleCloudStorageProviderMetadata;
import org.jclouds.osgi.ApiRegistry;
import org.jclouds.osgi.ProviderRegistry;
import org.jclouds.providers.ProviderMetadata;
import org.jclouds.s3.S3ApiMetadata;
import org.jclouds.s3.reference.S3Constants;

/**
 * Class responsible for holding all of the tiered storage configuration data
 * that is set in the global Pulsar broker.conf file.
 * <p>
 * This class is used by the BlobStoreManagedLedgerOffloader to determine which
 * JCloud provider to use for Tiered Storage offloand, along with the associated
 * properties such as region, bucket, user credentials, etc.
 * </p>
 */
@Slf4j
public class TieredStorageConfiguration {

    private static final long serialVersionUID = 1L;

    public static final String BLOB_STORE_PROVIDER_KEY = "managedLedgerOffloadDriver";

    public static final String METADATA_FIELD_BUCKET = "bucket";

    public static final String METADATA_FIELD_REGION = "region";

    public static final String METADATA_FIELD_ENDPOINT = "serviceEndpoint";

    public static final String METADATA_FIELD_MAX_BLOCK_SIZE = "maxBlockSizeInBytes";

    public static final String METADATA_FIELD_MIN_BLOCK_SIZE = "minBlockSizeInBytes";

    public static final String METADATA_FIELD_READ_BUFFER_SIZE = "readBufferSizeInBytes";

    public static final String METADATA_FIELD_WRITE_BUFFER_SIZE = "writeBufferSizeInBytes";

    public static final String OFFLOADER_PROPERTY_PREFIX = "managedLedgerOffload";

    public static final String MAX_OFFLOAD_SEGMENT_ROLLOVER_TIME_SEC = "maxOffloadSegmentRolloverTimeInSeconds";

    public static final String MIN_OFFLOAD_SEGMENT_ROLLOVER_TIME_SEC = "minOffloadSegmentRolloverTimeInSeconds";

    public static final long DEFAULT_MAX_SEGMENT_TIME_IN_SECOND = 600;

    public static final long DEFAULT_MIN_SEGMENT_TIME_IN_SECOND = 0;

    public static final String MAX_OFFLOAD_SEGMENT_SIZE_IN_BYTES = "maxOffloadSegmentSizeInBytes";

    public static final long DEFAULT_MAX_SEGMENT_SIZE_IN_BYTES = 1024 * 1024 * 1024;

    protected static final int MB = 1024 * 1024;

    public static final String GCS_ACCOUNT_KEY_FILE_FIELD = "gcsManagedLedgerOffloadServiceAccountKeyFile";

    public static final String S3_ID_FIELD = "s3ManagedLedgerOffloadCredentialId";

    public static final String S3_SECRET_FIELD = "s3ManagedLedgerOffloadCredentialSecret";

    public static final String S3_ROLE_FIELD = "s3ManagedLedgerOffloadRole";

    public static final String S3_ROLE_SESSION_NAME_FIELD = "s3ManagedLedgerOffloadRoleSessionName";

    public static TieredStorageConfiguration create(Properties props) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TieredStorageConfiguration create(Map<String, String> props) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Getter
    private final Map<String, String> configProperties;

    @Getter
    private Supplier<Credentials> credentials;

    private JCloudBlobStoreProvider provider;

    public TieredStorageConfiguration(Map<String, String> configProperties) {
        if (configProperties != null) {
            this.configProperties = configProperties;
        } else {
            throw new IllegalArgumentException("configProperties cannot be null");
        }
    }

    public List<String> getKeys(String property) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private String getKeyName(String property) {
        StringBuilder sb = new StringBuilder();
        sb.append(OFFLOADER_PROPERTY_PREFIX).append(StringUtils.capitalize(property));
        return sb.toString();
    }

    private String getBackwardCompatibleKey(String property) {
        switch(getProvider()) {
            case AWS_S3:
                return new StringBuilder().append("s3ManagedLedgerOffload").append(StringUtils.capitalize(property)).toString();
            case GOOGLE_CLOUD_STORAGE:
                return new StringBuilder().append("gcsManagedLedgerOffload").append(StringUtils.capitalize(property)).toString();
            default:
                return null;
        }
    }

    public String getBlobStoreProviderKey() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getDriver() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getRegion() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setRegion(String s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getBucket() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getServiceEndpoint() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMaxSegmentTimeInSecond() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMinSegmentTimeInSecond() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long getMaxSegmentSizeInBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setServiceEndpoint(String s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getConfigProperty(String propertyName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public JCloudBlobStoreProvider getProvider() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setProvider(JCloudBlobStoreProvider provider) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Integer getMaxBlockSizeInBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Integer getMinBlockSizeInBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Integer getReadBufferSizeInBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Integer getWriteBufferSizeInBytes() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Supplier<Credentials> getProviderCredentials() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setProviderCredentials(Supplier<Credentials> credentials) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void validate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ProviderMetadata getProviderMetadata() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BlobStoreLocation getBlobStoreLocation() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public BlobStore getBlobStore() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Map<String, String> getOffloadDriverMetadata() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected Properties getOverrides() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /*
     * Interfaces for the JCloudBlobStoreProvider's to implement
     */
    /**
     * Checks the given TieredStorageConfiguration to see if all of the
     * required properties are set, and that all properties are valid.
     */
    public interface ConfigValidation {

        void validate(TieredStorageConfiguration config) throws IllegalArgumentException;
    }

    /**
     * Constructs the proper credentials for the given JCloud provider
     * from the given TieredStorageConfiguration.
     */
    public interface CredentialBuilder {

        void buildCredentials(TieredStorageConfiguration config);
    }

    /**
     * Builds a JCloudprovider BlobStore from the TieredStorageConfiguration,
     * which allows us to publish and retrieve data blocks from the external
     * storage system.
     */
    public interface BlobStoreBuilder {

        BlobStore getBlobStore(TieredStorageConfiguration config);
    }
}
