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

import static org.apache.pulsar.common.util.FieldParser.value;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

/**
 * Definition of the offload policies.
 */
@Slf4j
@Data
@NoArgsConstructor
public class OffloadPoliciesImpl implements Serializable, OffloadPolicies {

    private static final long serialVersionUID = 0L;

    public static final List<Field> CONFIGURATION_FIELDS;

    static {
        List<Field> temp = new ArrayList<>();
        Class<OffloadPoliciesImpl> clazz = OffloadPoliciesImpl.class;
        Field[] fields = clazz.getDeclaredFields();
        for (Field field : fields) {
            if (field.isAnnotationPresent(Configuration.class)) {
                temp.add(field);
            }
        }
        CONFIGURATION_FIELDS = Collections.unmodifiableList(temp);
    }

    public static final List<String> INTERNAL_SUPPORTED_DRIVER = List.of("S3", "aws-s3", "google-cloud-storage", "filesystem", "azureblob", "aliyun-oss");

    public static final List<String> DRIVER_NAMES;

    static {
        String extraDrivers = System.getProperty("pulsar.extra.offload.drivers", "");
        if (extraDrivers.trim().isEmpty()) {
            DRIVER_NAMES = INTERNAL_SUPPORTED_DRIVER;
        } else {
            List<String> driverList = new ArrayList<>(INTERNAL_SUPPORTED_DRIVER);
            driverList.addAll(Arrays.stream(StringUtils.split(extraDrivers, ',')).map(String::trim).collect(Collectors.toSet()));
            DRIVER_NAMES = Collections.unmodifiableList(driverList);
        }
    }

    // 64MiB
    public static final int DEFAULT_MAX_BLOCK_SIZE_IN_BYTES = 64 * 1024 * 1024;

    // 128MiB
    public static final int DEFAULT_GCS_MAX_BLOCK_SIZE_IN_BYTES = 128 * 1024 * 1024;

    // 1MiB
    public static final int DEFAULT_READ_BUFFER_SIZE_IN_BYTES = 1024 * 1024;

    public static final int DEFAULT_OFFLOAD_MAX_THREADS = 2;

    public static final int DEFAULT_OFFLOAD_READ_THREADS = 2;

    public static final int DEFAULT_OFFLOAD_MAX_PREFETCH_ROUNDS = 1;

    public static final String DEFAULT_OFFLOADER_DIRECTORY = "./offloaders";

    public static final Long DEFAULT_OFFLOAD_THRESHOLD_IN_BYTES = null;

    public static final Long DEFAULT_OFFLOAD_THRESHOLD_IN_SECONDS = null;

    public static final Long DEFAULT_OFFLOAD_DELETION_LAG_IN_MILLIS = null;

    public static final String EXTRA_CONFIG_PREFIX = "managedLedgerOffloadExtraConfig";

    public static final String OFFLOAD_THRESHOLD_NAME_IN_CONF_FILE = "managedLedgerOffloadAutoTriggerSizeThresholdBytes";

    public static final String DELETION_LAG_NAME_IN_CONF_FILE = "managedLedgerOffloadDeletionLagMs";

    public static final String DATA_READ_PRIORITY_NAME_IN_CONF_FILE = "managedLedgerDataReadPriority";

    public static final OffloadedReadPriority DEFAULT_OFFLOADED_READ_PRIORITY = null;

    // common config
    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String offloadersDirectory = DEFAULT_OFFLOADER_DIRECTORY;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String managedLedgerOffloadDriver = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Integer managedLedgerOffloadMaxThreads = DEFAULT_OFFLOAD_MAX_THREADS;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Integer managedLedgerOffloadReadThreads = DEFAULT_OFFLOAD_READ_THREADS;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Integer managedLedgerOffloadPrefetchRounds = DEFAULT_OFFLOAD_MAX_PREFETCH_ROUNDS;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Long managedLedgerOffloadThresholdInSeconds = DEFAULT_OFFLOAD_THRESHOLD_IN_SECONDS;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Long managedLedgerOffloadThresholdInBytes = DEFAULT_OFFLOAD_THRESHOLD_IN_BYTES;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Long managedLedgerOffloadDeletionLagInMillis = DEFAULT_OFFLOAD_DELETION_LAG_IN_MILLIS;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private OffloadedReadPriority managedLedgerOffloadedReadPriority = DEFAULT_OFFLOADED_READ_PRIORITY;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Map<String, String> managedLedgerExtraConfigurations = new HashMap<>();

    // s3 config, set by service configuration or cli
    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String s3ManagedLedgerOffloadRegion = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String s3ManagedLedgerOffloadBucket = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String s3ManagedLedgerOffloadServiceEndpoint = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Integer s3ManagedLedgerOffloadMaxBlockSizeInBytes = DEFAULT_MAX_BLOCK_SIZE_IN_BYTES;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Integer s3ManagedLedgerOffloadReadBufferSizeInBytes = DEFAULT_READ_BUFFER_SIZE_IN_BYTES;

    // s3 config, set by service configuration
    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String s3ManagedLedgerOffloadCredentialId = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String s3ManagedLedgerOffloadCredentialSecret = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String s3ManagedLedgerOffloadRole = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String s3ManagedLedgerOffloadRoleSessionName = "pulsar-s3-offload";

    // gcs config, set by service configuration or cli
    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String gcsManagedLedgerOffloadRegion = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String gcsManagedLedgerOffloadBucket = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Integer gcsManagedLedgerOffloadMaxBlockSizeInBytes = DEFAULT_GCS_MAX_BLOCK_SIZE_IN_BYTES;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Integer gcsManagedLedgerOffloadReadBufferSizeInBytes = DEFAULT_READ_BUFFER_SIZE_IN_BYTES;

    // gcs config, set by service configuration
    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String gcsManagedLedgerOffloadServiceAccountKeyFile = null;

    // file system config, set by service configuration
    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String fileSystemProfilePath = null;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String fileSystemURI = null;

    // --------- new offload configurations ---------
    // they are universal configurations and could be used to `aws-s3`, `google-cloud-storage` or `azureblob`.
    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String managedLedgerOffloadBucket;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String managedLedgerOffloadRegion;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private String managedLedgerOffloadServiceEndpoint;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Integer managedLedgerOffloadMaxBlockSizeInBytes;

    @Configuration
    @JsonProperty(access = JsonProperty.Access.READ_WRITE)
    private Integer managedLedgerOffloadReadBufferSizeInBytes;

    public static OffloadPoliciesImpl create(String driver, String region, String bucket, String endpoint, String role, String roleSessionName, String credentialId, String credentialSecret, Integer maxBlockSizeInBytes, Integer readBufferSizeInBytes, Long offloadThresholdInBytes, Long offloadThresholdInSeconds, Long offloadDeletionLagInMillis, OffloadedReadPriority readPriority) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static OffloadPoliciesImpl create(Properties properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static OffloadPoliciesImplBuilder builder() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void compatibleWithBrokerConfigFile(Properties properties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean driverSupported() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String getSupportedDriverNames() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isS3Driver() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isGcsDriver() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isFileSystemDriver() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean bucketValid() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Properties toProperties() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static void setProperty(Properties properties, String key, Object value) {
        if (value != null) {
            properties.setProperty(key, "" + value);
        }
    }

    @Target(ElementType.FIELD)
    @Retention(RetentionPolicy.RUNTIME)
    private @interface Configuration {
    }

    public static OffloadPoliciesImpl oldPoliciesCompatible(OffloadPoliciesImpl nsLevelPolicies, Policies policies) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static OffloadPoliciesImpl mergeConfiguration(OffloadPoliciesImpl topicLevelPolicies, OffloadPoliciesImpl nsLevelPolicies, Properties brokerProperties) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static Map<String, String> mergeManagedLedgerExtraConfigurations(OffloadPoliciesImpl topicLevelPolicies, OffloadPoliciesImpl nsLevelPolicies, Properties brokerProperties) {
        Map<String, String> mergedExtraConfigurations = new HashMap<>();
        putAllExtraConfigurations(mergedExtraConfigurations, getExtraConfigurations(brokerProperties));
        if (nsLevelPolicies != null) {
            putAllExtraConfigurations(mergedExtraConfigurations, nsLevelPolicies.getManagedLedgerExtraConfigurations());
        }
        if (topicLevelPolicies != null) {
            putAllExtraConfigurations(mergedExtraConfigurations, topicLevelPolicies.getManagedLedgerExtraConfigurations());
        }
        return mergedExtraConfigurations.isEmpty() ? null : mergedExtraConfigurations;
    }

    private static void putAllExtraConfigurations(Map<String, String> target, Map<String, String> extraConfigurations) {
        if (extraConfigurations != null && !extraConfigurations.isEmpty()) {
            target.putAll(extraConfigurations);
        }
    }

    /**
     * Make configurations of the OffloadPolicies compatible with the config file.
     *
     * <p>The names of the fields {@link OffloadPoliciesImpl#managedLedgerOffloadDeletionLagInMillis}
     * and {@link OffloadPoliciesImpl#managedLedgerOffloadThresholdInBytes} are not matched with
     * config file (broker.conf or standalone.conf).
     *
     * @param properties broker configuration properties
     * @param field filed
     * @return field value
     */
    private static Object getCompatibleValue(Properties properties, Field field) {
        Object object;
        if (field.getName().equals("managedLedgerExtraConfigurations")) {
            return getExtraConfigurations(properties);
        } else if (field.getName().equals("managedLedgerOffloadThresholdInBytes")) {
            object = properties.getProperty("managedLedgerOffloadThresholdInBytes", properties.getProperty(OFFLOAD_THRESHOLD_NAME_IN_CONF_FILE));
        } else if (field.getName().equals("managedLedgerOffloadDeletionLagInMillis")) {
            object = properties.getProperty("managedLedgerOffloadDeletionLagInMillis", properties.getProperty(DELETION_LAG_NAME_IN_CONF_FILE));
        } else if (field.getName().equals("managedLedgerOffloadedReadPriority")) {
            object = properties.getProperty("managedLedgerOffloadedReadPriority", properties.getProperty(DATA_READ_PRIORITY_NAME_IN_CONF_FILE));
        } else {
            object = properties.get(field.getName());
        }
        return value((String) object, field);
    }

    private static Map<String, String> getExtraConfigurations(Properties properties) {
        Map<String, String> extraConfigurations = properties.entrySet().stream().filter(entry -> entry.getKey().toString().startsWith(EXTRA_CONFIG_PREFIX)).collect(Collectors.toMap(entry -> entry.getKey().toString().replaceFirst(EXTRA_CONFIG_PREFIX, ""), entry -> entry.getValue().toString()));
        return extraConfigurations.isEmpty() ? null : extraConfigurations;
    }

    public static class OffloadPoliciesImplBuilder implements OffloadPolicies.Builder {

        private OffloadPoliciesImpl impl = new OffloadPoliciesImpl();

        public OffloadPoliciesImplBuilder offloadersDirectory(String offloadersDirectory) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadDriver(String managedLedgerOffloadDriver) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadMaxThreads(Integer managedLedgerOffloadMaxThreads) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadReadThreads(Integer managedLedgerOffloadReadThreads) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadPrefetchRounds(Integer managedLedgerOffloadPrefetchRounds) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadThresholdInBytes(Long managedLedgerOffloadThresholdInBytes) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public OffloadPoliciesImplBuilder managedLedgerOffloadThresholdInSeconds(Long managedLedgerOffloadThresholdInSeconds) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadDeletionLagInMillis(Long managedLedgerOffloadDeletionLagInMillis) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadedReadPriority(OffloadedReadPriority managedLedgerOffloadedReadPriority) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder s3ManagedLedgerOffloadRegion(String s3ManagedLedgerOffloadRegion) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder s3ManagedLedgerOffloadBucket(String s3ManagedLedgerOffloadBucket) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder s3ManagedLedgerOffloadServiceEndpoint(String s3ManagedLedgerOffloadServiceEndpoint) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder s3ManagedLedgerOffloadMaxBlockSizeInBytes(Integer s3ManagedLedgerOffloadMaxBlockSizeInBytes) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder s3ManagedLedgerOffloadReadBufferSizeInBytes(Integer s3ManagedLedgerOffloadReadBufferSizeInBytes) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder s3ManagedLedgerOffloadCredentialId(String s3ManagedLedgerOffloadCredentialId) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder s3ManagedLedgerOffloadCredentialSecret(String s3ManagedLedgerOffloadCredentialSecret) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder s3ManagedLedgerOffloadRole(String s3ManagedLedgerOffloadRole) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public Builder setS3ManagedLedgerOffloadRoleSessionName(String s3ManagedLedgerOffloadRoleSessionName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder s3ManagedLedgerOffloadRoleSessionName(String s3ManagedLedgerOffloadRoleSessionName) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder gcsManagedLedgerOffloadRegion(String gcsManagedLedgerOffloadRegion) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder gcsManagedLedgerOffloadBucket(String gcsManagedLedgerOffloadBucket) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder gcsManagedLedgerOffloadMaxBlockSizeInBytes(Integer gcsManagedLedgerOffloadMaxBlockSizeInBytes) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder gcsManagedLedgerOffloadReadBufferSizeInBytes(Integer gcsManagedLedgerOffloadReadBufferSizeInBytes) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder gcsManagedLedgerOffloadServiceAccountKeyFile(String gcsManagedLedgerOffloadServiceAccountKeyFile) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder fileSystemProfilePath(String fileSystemProfilePath) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder fileSystemURI(String fileSystemURI) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadBucket(String managedLedgerOffloadBucket) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadRegion(String managedLedgerOffloadRegion) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadServiceEndpoint(String managedLedgerOffloadServiceEndpoint) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadMaxBlockSizeInBytes(Integer managedLedgerOffloadMaxBlockSizeInBytes) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImplBuilder managedLedgerOffloadReadBufferSizeInBytes(Integer managedLedgerOffloadReadBufferSizeInBytes) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public OffloadPoliciesImpl build() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
