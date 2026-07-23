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

import java.io.IOException;
import java.util.concurrent.ScheduledExecutorService;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks;
import org.apache.bookkeeper.util.StringUtils;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.zookeeper.AsyncCallback;

@Slf4j
class LongHierarchicalLedgerManager extends AbstractHierarchicalLedgerManager {

    public LongHierarchicalLedgerManager(MetadataStore store, ScheduledExecutorService scheduler, String ledgerRootPath) {
        super(store, scheduler, ledgerRootPath);
    }

    public long getLedgerId(String pathName) throws IOException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public String getLedgerPath(long ledgerId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    //
    // Active Ledger Manager
    //
    public void asyncProcessLedgers(final BookkeeperInternalCallbacks.Processor<Long> processor, final AsyncCallback.VoidCallback finalCb, final Object context, final int successRc, final int failureRc) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private class RecursiveProcessor implements BookkeeperInternalCallbacks.Processor<String> {

        private final int level;

        private final String path;

        private final BookkeeperInternalCallbacks.Processor<Long> processor;

        private final Object context;

        private final int successRc;

        private final int failureRc;

        private RecursiveProcessor(int level, String path, BookkeeperInternalCallbacks.Processor<Long> processor, Object context, int successRc, int failureRc) {
            this.level = level;
            this.path = path;
            this.processor = processor;
            this.context = context;
            this.successRc = successRc;
            this.failureRc = failureRc;
        }

        @Override
        public void process(String lNode, AsyncCallback.VoidCallback cb) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    protected String getLedgerParentNodeRegex() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
