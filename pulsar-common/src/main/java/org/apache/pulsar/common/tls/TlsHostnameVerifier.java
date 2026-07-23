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
/**
 * From Apache HTTP client
 */
package org.apache.pulsar.common.tls;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.security.cert.Certificate;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import javax.naming.InvalidNameException;
import javax.naming.NamingException;
import javax.naming.directory.Attribute;
import javax.naming.directory.Attributes;
import javax.naming.ldap.LdapName;
import javax.naming.ldap.Rdn;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import javax.security.auth.x500.X500Principal;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class TlsHostnameVerifier implements HostnameVerifier {

    enum HostNameType {

        IPv4(7), IPv6(7), DNS(2);

        final int subjectType;

        HostNameType(final int subjectType) {
            this.subjectType = subjectType;
        }
    }

    private final PublicSuffixMatcher publicSuffixMatcher;

    public TlsHostnameVerifier(final PublicSuffixMatcher publicSuffixMatcher) {
        this.publicSuffixMatcher = publicSuffixMatcher;
    }

    public TlsHostnameVerifier() {
        this(null);
    }

    @Override
    public boolean verify(final String host, final SSLSession session) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void verify(final String host, final X509Certificate cert) throws SSLException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static void matchIPAddress(final String host, final List<SubjectName> subjectAlts) throws SSLException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static void matchIPv6Address(final String host, final List<SubjectName> subjectAlts) throws SSLException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static void matchDNSName(final String host, final List<SubjectName> subjectAlts, final PublicSuffixMatcher publicSuffixMatcher) throws SSLException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static void matchCN(final String host, final String cn, final PublicSuffixMatcher publicSuffixMatcher) throws SSLException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static boolean matchDomainRoot(final String host, final String domainRoot) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private static boolean matchIdentity(final String host, final String identity, final PublicSuffixMatcher publicSuffixMatcher, final boolean strict) {
        if (publicSuffixMatcher != null && host.contains(".")) {
            if (!matchDomainRoot(host, publicSuffixMatcher.getDomainRoot(identity, DomainType.ICANN))) {
                return false;
            }
        }
        // RFC 2818, 3.1. Server Identity
        // "...Names may contain the wildcard
        // character * which is considered to match any single domain name
        // component or component fragment..."
        // Based on this statement presuming only singular wildcard is legal
        final int asteriskIdx = identity.indexOf('*');
        if (asteriskIdx != -1) {
            final String prefix = identity.substring(0, asteriskIdx);
            final String suffix = identity.substring(asteriskIdx + 1);
            if (!prefix.isEmpty() && !host.startsWith(prefix)) {
                return false;
            }
            if (!suffix.isEmpty() && !host.endsWith(suffix)) {
                return false;
            }
            // Additional sanity checks on content selected by wildcard can be done here
            if (strict) {
                final String remainder = host.substring(prefix.length(), host.length() - suffix.length());
                return !remainder.contains(".");
            }
            return true;
        }
        return host.equalsIgnoreCase(identity);
    }

    static boolean matchIdentity(final String host, final String identity, final PublicSuffixMatcher publicSuffixMatcher) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static boolean matchIdentity(final String host, final String identity) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static boolean matchIdentityStrict(final String host, final String identity, final PublicSuffixMatcher publicSuffixMatcher) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static boolean matchIdentityStrict(final String host, final String identity) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static String extractCN(final String subjectPrincipal) throws SSLException {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static HostNameType determineHostFormat(final String host) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static List<SubjectName> getSubjectAltNames(final X509Certificate cert) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /*
     * Normalize IPv6 or DNS name.
     */
    static String normaliseAddress(final String hostname) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
