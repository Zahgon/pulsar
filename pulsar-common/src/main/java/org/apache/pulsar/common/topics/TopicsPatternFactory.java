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
package org.apache.pulsar.common.topics;

import java.util.regex.Pattern;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;

/**
 * Factory class for creating instances of TopicsPattern based on different regex implementations.
 * It supports JDK regex, RE2J regex, and a fallback mechanism for RE2J with JDK.
 */
@UtilityClass
@Slf4j
public class TopicsPatternFactory {

    public static TopicsPattern create(Pattern jdkPattern) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TopicsPattern create(String regex, TopicsPattern.RegexImplementation implementation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static TopicsPattern matchAll() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static TopicsPattern internalCreate(String inputPattern, String regexWithoutTopicDomainScheme, TopicsPattern.RegexImplementation implementation) {
        if (TopicList.ALL_TOPICS_PATTERN.equals(regexWithoutTopicDomainScheme)) {
            return matchAll();
        }
        switch(implementation) {
            case RE2J:
                return new RE2JTopicsPattern(inputPattern, regexWithoutTopicDomainScheme);
            case JDK:
                return new JDKTopicsPattern(inputPattern, regexWithoutTopicDomainScheme);
            case RE2J_WITH_JDK_FALLBACK:
                try {
                    return new RE2JTopicsPattern(inputPattern, regexWithoutTopicDomainScheme);
                } catch (com.google.re2j.PatternSyntaxException e) {
                    if (log.isDebugEnabled()) {
                        log.debug("Failed to compile regex pattern '{}' with RE2J, fallback to JDK", regexWithoutTopicDomainScheme, e);
                    }
                    // Fallback to JDK implementation if RE2J fails
                    return new JDKTopicsPattern(inputPattern, regexWithoutTopicDomainScheme);
                }
            default:
                throw new IllegalArgumentException("Unknown RegexImplementation: " + implementation);
        }
    }
}
