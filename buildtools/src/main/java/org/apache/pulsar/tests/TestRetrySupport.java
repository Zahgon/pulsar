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
package org.apache.pulsar.tests;

import java.lang.reflect.Method;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.ITestResult;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;

/**
 * Adds support for resetting the internal state of the test
 * by calling "cleanup" and "setup" methods before running a test method
 * after a previous test method has failed.
 *
 * This is useful for making test retries to work on classes which use BeforeClass
 * and AfterClass methods to setup a test environment that is shared across all test methods in the test
 * class.
 *
 * The setup method implementation must call incrementSetupNumber method and the cleanup method must call
 * markCurrentSetupNumberCleaned method. This is required by the state tracking logic.
 */
public abstract class TestRetrySupport {

    private static final Logger LOG = LoggerFactory.getLogger(TestRetrySupport.class);

    private int currentSetupNumber;

    private int failedSetupNumber = -1;

    private int cleanedUpSetupNumber;

    @BeforeMethod(alwaysRun = true)
    public final void stateCheck(Method method) throws Exception {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @AfterMethod(alwaysRun = true)
    public final void failureCheck(ITestResult testResult, Method method) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final void incrementSetupNumber() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final void markCurrentSetupNumberCleaned() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Initializes the test environment state.
     *
     * The implementation of this method must call incrementSetupNumber method.
     */
    protected abstract void setup() throws Exception;

    /**
     * Cleans up the state of the environment.
     *
     * The implementation of this method must call the markCurrentSetupNumberCleaned method.
     */
    protected abstract void cleanup() throws Exception;
}
