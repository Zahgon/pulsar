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

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.re2j.Pattern;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.experimental.UtilityClass;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;

@UtilityClass
public class TopicList {

    public static final String ALL_TOPICS_PATTERN = ".*";

    private static final String SCHEME_SEPARATOR = "://";

    private static final Pattern SCHEME_SEPARATOR_PATTERN = Pattern.compile(Pattern.quote(SCHEME_SEPARATOR));

    public static List<String> filterTopics(List<String> original, java.util.regex.Pattern jdkPattern) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // get topics that match 'topicsPattern' from original topics list
    // matching is performed with base topic names, without partition part
    public static List<String> filterTopics(List<String> original, String regex, TopicsPattern.RegexImplementation topicsPatternImplementation) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static List<String> filterTopics(List<String> original, TopicsPattern topicsPattern) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <R> R filterTopics(List<String> original, TopicsPattern topicsPattern, Collector<String, ?, R> collector) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Stream<String> filterTopicsToStream(List<String> original, TopicsPattern topicsPattern) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static List<String> filterSystemTopic(List<String> original) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String calculateHash(Collection<String> topics) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // get topics, which are contained in list1, and not in list2
    public static Set<String> minus(Collection<String> list1, Collection<String> list2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String removeTopicDomainScheme(String originalRegexp) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
