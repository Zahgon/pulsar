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
package org.apache.pulsar.structuredeventlog.log4j2;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.message.StringMapMessage;
import org.apache.pulsar.structuredeventlog.Event;
import org.apache.pulsar.structuredeventlog.EventResources;
import org.apache.pulsar.structuredeventlog.EventResourcesImpl;

class Log4j2Event implements Event {

    private static final Logger stringLogger = LogManager.getLogger();

    private final Clock clock;

    private String traceId = null;

    private String parentId = null;

    private List<Object> attributes = null;

    private Level level = Level.INFO;

    private Throwable throwable = null;

    private Instant startTime = null;

    private final EventResourcesImpl resources;

    Log4j2Event(Clock clock, EventResourcesImpl parentResources) {
        this.clock = clock;
        this.resources = new EventResourcesImpl(parentResources);
    }

    @Override
    public Event newChildEvent() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event traceId(String traceId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event parentId(String parentId) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event timed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event sampled(Object samplingKey, int duration, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event resources(EventResources other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event resource(String key, Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event resource(String key, Supplier<String> value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event attr(String key, Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event attr(String key, Supplier<String> value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event exception(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event atError() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event atInfo() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Event atWarn() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void log(Enum<?> event) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void log(String event) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void logInternal(Logger logger, String msg) {
        StringMapMessage event = new StringMapMessage();
        event.with("msg", msg);
        if (traceId != null) {
            event.with("traceId", traceId);
        }
        if (parentId != null) {
            event.with("parentId", parentId);
        }
        resources.forEach(event::with);
        if (attributes != null) {
            EventResourcesImpl.forEach(attributes, event::with);
        }
        if (startTime != null) {
            event.with("startTimestamp", startTime.toString());
            event.with("durationMs", String.valueOf(Duration.between(startTime, clock.instant()).toMillis()));
        }
        switch(level) {
            case ERROR:
                if (throwable != null) {
                    logger.error(event, throwable);
                } else {
                    logger.error(event);
                }
                break;
            case WARN:
                if (throwable != null) {
                    logger.warn(event, throwable);
                } else {
                    logger.warn(event);
                }
                break;
            case INFO:
            default:
                if (throwable != null) {
                    logger.info(event, throwable);
                } else {
                    logger.info(event);
                }
                break;
        }
    }

    @Override
    public void stash() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private List<Object> getAttributes() {
        if (attributes == null) {
            attributes = new ArrayList<>();
        }
        return attributes;
    }

    enum Level {

        INFO, WARN, ERROR
    }
}
