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
package org.apache.pulsar.policies.data.loadbalancer;

/**
 * This class represents a object which reflects system resource usage per resource and the upper limit on the resource.
 */
public class SystemResourceUsage {

    /**
     * Definition of possible resource types.
     */
    public enum ResourceType {

        CPU, Memory, BandwidthIn, BandwidthOut
    }

    public ResourceUsage bandwidthIn;

    public ResourceUsage bandwidthOut;

    public ResourceUsage cpu;

    public ResourceUsage memory;

    public ResourceUsage directMemory;

    public SystemResourceUsage() {
        bandwidthIn = new ResourceUsage(-1, -1);
        bandwidthOut = new ResourceUsage(-1, -1);
        cpu = new ResourceUsage(-1, -1);
        memory = new ResourceUsage(-1, -1);
        directMemory = new ResourceUsage(-1, -1);
    }

    public ResourceUsage getBandwidthIn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBandwidthIn(ResourceUsage bandwidthIn) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ResourceUsage getBandwidthOut() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setBandwidthOut(ResourceUsage bandwidthOut) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ResourceUsage getCpu() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setCpu(ResourceUsage cpu) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ResourceUsage getMemory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setMemory(ResourceUsage memory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public ResourceUsage getDirectMemory() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void setDirectMemory(ResourceUsage directMemory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
