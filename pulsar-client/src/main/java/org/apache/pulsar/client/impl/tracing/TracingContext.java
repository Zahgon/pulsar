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
package org.apache.pulsar.client.impl.tracing;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.context.propagation.TextMapSetter;
import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.jspecify.annotations.Nullable;

/**
 * Utility class for managing OpenTelemetry tracing context in Pulsar messages.
 */
public class TracingContext {

    private static final TextMapGetter<Map<String, String>> GETTER = new TextMapGetter<Map<String, String>>() {

        @Override
        public Iterable<String> keys(Map<String, String> carrier) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Nullable
        @Override
        public String get(@Nullable Map<String, String> carrier, String key) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    };

    private static final TextMapSetter<Map<String, String>> SETTER = (carrier, key, value) -> {
        if (carrier != null) {
            carrier.put(key, value);
        }
    };

    public static Context extractContext(Message<?> message, TextMapPropagator propagator) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> void injectContext(TypedMessageBuilder<T> messageBuilder, Context context, TextMapPropagator propagator) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Span createProducerSpan(Tracer tracer, String topic, @Nullable Context parentContext) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Span createConsumerSpan(Tracer tracer, String topic, String subscription, Message<?> message, TextMapPropagator propagator) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void endSpan(Span span) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void endSpan(Span span, Throwable throwable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isValid(Span span) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static SpanContext getSpanContext(Span span) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
