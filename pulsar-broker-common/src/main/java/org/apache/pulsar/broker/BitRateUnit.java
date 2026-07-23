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
package org.apache.pulsar.broker;

public enum BitRateUnit {

    Bit {

        public double toBit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toKilobit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toMegabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toGigabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toByte(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double convert(double bitRate, BitRateUnit bitRateUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
    , Kilobit {

        public double toBit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toKilobit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toMegabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toGigabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toByte(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double convert(double bitRate, BitRateUnit bitRateUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
    , Megabit {

        public double toBit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toKilobit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toMegabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toGigabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toByte(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double convert(double bitRate, BitRateUnit bitRateUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
    , Gigabit {

        public double toBit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toKilobit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toMegabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toGigabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toByte(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double convert(double bitRate, BitRateUnit bitRateUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
    , Byte {

        public double toBit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toKilobit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toMegabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toGigabit(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double toByte(double bitRate) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public double convert(double bitRate, BitRateUnit bitRateUnit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
    ;

    static final int C0 = 1000;

    static final int C1 = 8;

    public double toBit(double bitRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double toKilobit(double bitRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double toMegabit(double bitRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double toGigabit(double bitRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double toByte(double bitRate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public double convert(double bitRate, BitRateUnit bitRateUnit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
