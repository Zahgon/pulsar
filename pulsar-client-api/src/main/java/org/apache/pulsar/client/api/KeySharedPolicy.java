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
package org.apache.pulsar.client.api;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.pulsar.common.classification.InterfaceAudience;
import org.apache.pulsar.common.classification.InterfaceStability;

/**
 * KeyShared policy for KeyShared subscription.
 */
@InterfaceAudience.Public
@InterfaceStability.Stable
public abstract class KeySharedPolicy implements Serializable {

    protected KeySharedMode keySharedMode;

    protected boolean allowOutOfOrderDelivery = false;

    public static final int DEFAULT_HASH_RANGE_SIZE = 2 << 15;

    public static KeySharedPolicyAutoSplit autoSplitHashRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static KeySharedPolicySticky stickyHashRange() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public abstract void validate();

    public KeySharedPolicy setAllowOutOfOrderDelivery(boolean allowOutOfOrderDelivery) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isAllowOutOfOrderDelivery() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public KeySharedMode getKeySharedMode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getHashRangeTotal() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Sticky attach topic with fixed hash range.
     *
     * <p>Total hash range size is 65536, using the sticky hash range policy should ensure that the provided ranges by
     * all consumers can cover the total hash range [0, 65535]. If not, while broker dispatcher can't find the consumer
     * for message, the cursor will rewind.
     */
    public static class KeySharedPolicySticky extends KeySharedPolicy {

        private static final long serialVersionUID = 1L;

        protected final List<Range> ranges;

        KeySharedPolicySticky() {
            this.keySharedMode = KeySharedMode.STICKY;
            this.ranges = new ArrayList<>();
        }

        public KeySharedPolicySticky ranges(List<Range> ranges) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public KeySharedPolicySticky ranges(Range... ranges) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void validate() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public List<Range> getRanges() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * Auto split hash range key shared policy.
     */
    public static class KeySharedPolicyAutoSplit extends KeySharedPolicy {

        private static final long serialVersionUID = 1L;

        KeySharedPolicyAutoSplit() {
            this.keySharedMode = KeySharedMode.AUTO_SPLIT;
        }

        @Override
        public void validate() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
