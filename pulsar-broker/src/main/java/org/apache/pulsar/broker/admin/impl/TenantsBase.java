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
package org.apache.pulsar.broker.admin.impl;

import io.swagger.annotations.ApiOperation;
import io.swagger.annotations.ApiParam;
import io.swagger.annotations.ApiResponse;
import io.swagger.annotations.ApiResponses;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.ws.rs.DELETE;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.QueryParam;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.container.Suspended;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.common.naming.NamedEntity;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TenantOperation;
import org.apache.pulsar.common.util.FutureUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TenantsBase extends PulsarWebResource {

    private static final Logger log = LoggerFactory.getLogger(TenantsBase.class);

    @GET
    @ApiOperation(value = "Get the list of existing tenants.", response = String.class, responseContainer = "List")
    @ApiResponses(value = { @ApiResponse(code = 403, message = "The requester doesn't have admin permissions"), @ApiResponse(code = 404, message = "Tenant doesn't exist") })
    public void getTenants(@Suspended final AsyncResponse asyncResponse) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @GET
    @Path("/{tenant}")
    @ApiOperation(value = "Get the admin configuration for a given tenant.", response = TenantInfo.class)
    @ApiResponses(value = { @ApiResponse(code = 403, message = "The requester doesn't have admin permissions"), @ApiResponse(code = 404, message = "Tenant does not exist") })
    public void getTenantAdmin(@Suspended final AsyncResponse asyncResponse, @ApiParam(value = "The tenant name") @PathParam("tenant") String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @PUT
    @Path("/{tenant}")
    @ApiOperation(value = "Create a new tenant.", notes = "This operation requires Pulsar super-user privileges.")
    @ApiResponses(value = { @ApiResponse(code = 204, message = "Operation successful"), @ApiResponse(code = 403, message = "The requester doesn't have admin permissions"), @ApiResponse(code = 409, message = "Tenant already exists"), @ApiResponse(code = 412, message = "Tenant name is not valid"), @ApiResponse(code = 412, message = "Clusters can not be empty"), @ApiResponse(code = 412, message = "Clusters do not exist") })
    public void createTenant(@Suspended final AsyncResponse asyncResponse, @ApiParam(value = "The tenant name") @PathParam("tenant") String tenant, @ApiParam(value = "TenantInfo") TenantInfoImpl tenantInfo) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @POST
    @Path("/{tenant}")
    @ApiOperation(value = "Update the admins for a tenant.", notes = "This operation requires Pulsar super-user privileges.")
    @ApiResponses(value = { @ApiResponse(code = 204, message = "Operation successful"), @ApiResponse(code = 403, message = "The requester doesn't have admin permissions"), @ApiResponse(code = 404, message = "Tenant does not exist"), @ApiResponse(code = 409, message = "Tenant already exists"), @ApiResponse(code = 412, message = "Clusters can not be empty"), @ApiResponse(code = 412, message = "Clusters do not exist") })
    public void updateTenant(@Suspended final AsyncResponse asyncResponse, @ApiParam(value = "The tenant name") @PathParam("tenant") String tenant, @ApiParam(value = "TenantInfo") TenantInfoImpl newTenantAdmin) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @DELETE
    @Path("/{tenant}")
    @ApiOperation(value = "Delete a tenant and all namespaces and topics under it.")
    @ApiResponses(value = { @ApiResponse(code = 204, message = "Operation successful"), @ApiResponse(code = 403, message = "The requester doesn't have admin permissions"), @ApiResponse(code = 404, message = "Tenant does not exist"), @ApiResponse(code = 405, message = "Broker doesn't allow forced deletion of tenants"), @ApiResponse(code = 409, message = "The tenant still has active namespaces") })
    public void deleteTenant(@Suspended final AsyncResponse asyncResponse, @PathParam("tenant") @ApiParam(value = "The tenant name") String tenant, @QueryParam("force") @DefaultValue("false") boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeleteTenant(String tenant, boolean force) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeleteTenantAsync(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected CompletableFuture<Void> internalDeleteTenantAsyncForcefully(String tenant) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private CompletableFuture<Void> validateClustersAsync(TenantInfo info) {
        if (info == null) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED, "TenantInfo is null"));
        }
        Set<String> allowedClusters = info.getAllowedClusters();
        if (allowedClusters == null) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED, "Clusters cannot be null"));
        }
        Set<String> cleanedClusters = allowedClusters.stream().filter(c -> !StringUtils.isBlank(c)).collect(Collectors.toSet());
        if (cleanedClusters.isEmpty() || allowedClusters.stream().anyMatch(StringUtils::isBlank)) {
            log.warn("[{}] Validation failed: allowed clusters are empty or contain blanks", clientAppId());
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED, "Clusters cannot be empty or blank"));
        }
        return clusterResources().listAsync().thenAccept(availableClusters -> {
            List<String> nonexistentClusters = allowedClusters.stream().filter(cluster -> !availableClusters.contains(cluster)).collect(Collectors.toList());
            if (nonexistentClusters.size() > 0) {
                log.warn("[{}] Failed to validate due to clusters {} do not exist", clientAppId(), nonexistentClusters);
                throw new RestException(Status.PRECONDITION_FAILED, "Clusters do not exist");
            }
        });
    }

    private CompletableFuture<Void> validateAdminRoleAsync(TenantInfoImpl info) {
        if (info.getAdminRoles() != null && !info.getAdminRoles().isEmpty()) {
            for (String adminRole : info.getAdminRoles()) {
                if (!StringUtils.trim(adminRole).equals(adminRole)) {
                    log.warn("[{}] Failed to validate due to adminRole {} contains whitespace in the beginning or end.", clientAppId(), adminRole);
                    return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED, "AdminRoles contains whitespace in the beginning or end."));
                }
            }
        }
        return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Boolean> validateBothSuperUserAndTenantOperation(String tenant, TenantOperation operation) {
        final var superUserValidationFuture = validateSuperUserAccessAsync();
        final var tenantOperationValidationFuture = validateTenantOperationAsync(tenant, operation);
        return CompletableFuture.allOf(superUserValidationFuture, tenantOperationValidationFuture).handle((__, err) -> {
            if (!superUserValidationFuture.isCompletedExceptionally() || !tenantOperationValidationFuture.isCompletedExceptionally()) {
                return true;
            }
            if (log.isDebugEnabled()) {
                Throwable superUserValidationException = null;
                try {
                    superUserValidationFuture.join();
                } catch (Throwable ex) {
                    superUserValidationException = FutureUtil.unwrapCompletionException(ex);
                }
                Throwable brokerOperationValidationException = null;
                try {
                    tenantOperationValidationFuture.join();
                } catch (Throwable ex) {
                    brokerOperationValidationException = FutureUtil.unwrapCompletionException(ex);
                }
                log.debug("validateBothTenantOperationAndSuperUser failed." + " originalPrincipal={} clientAppId={} operation={} " + "superuserValidationError={} tenantOperationValidationError={}", originalPrincipal(), clientAppId(), operation.toString(), superUserValidationException, brokerOperationValidationException);
            }
            throw new RestException(Status.UNAUTHORIZED, String.format("Unauthorized to validateBothTenantOperationAndSuperUser for" + " originalPrincipal [%s] and clientAppId [%s] " + "about operation [%s] ", originalPrincipal(), clientAppId(), operation.toString()));
        });
    }
}
