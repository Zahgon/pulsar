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
package org.apache.pulsar.io.core;

import java.util.concurrent.LinkedBlockingQueue;
import org.apache.pulsar.functions.api.Record;

/**
 * Pulsar's Push Source Abstract.
 */
public abstract class AbstractPushSource<T> {

    private static class NullRecord implements Record {

        @Override
        public Object getValue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private static class ErrorNotifierRecord implements Record {

        private final Exception e;

        public ErrorNotifierRecord(Exception e) {
            this.e = e;
        }

        @Override
        public Object getValue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public Exception getException() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    private LinkedBlockingQueue<Record<T>> queue;

    private static final int DEFAULT_QUEUE_LENGTH = 1000;

    private final NullRecord nullRecord = new NullRecord();

    public AbstractPushSource() {
        this.queue = new LinkedBlockingQueue<>(this.getQueueLength());
    }

    protected Record<T> readNext() throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void consume(Record<T> record) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public int getQueueLength() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void notifyError(Exception ex) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
