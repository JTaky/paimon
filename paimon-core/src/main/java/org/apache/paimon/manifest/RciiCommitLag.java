/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.manifest;

import javax.annotation.Nullable;

/** Wire values shared by the multiplex writer, checkpoint committer and Iceberg REST client. */
public final class RciiCommitLag {

    public static final String REPORTER_ENV = "DD_RCII_COMMIT_LAG_REPORTER";
    public static final String INPUT_MIN_MS = "dd.rcii.input-min-ms";
    public static final long UNKNOWN_TIMESTAMP = Long.MIN_VALUE;

    private RciiCommitLag() {}

    @Nullable
    public static String reporterClassName() {
        try {
            String name = System.getenv(REPORTER_ENV);
            return name == null || name.isEmpty() ? null : name;
        } catch (SecurityException denied) {
            return null;
        }
    }

    public static long normalizeInputTimestamp(long timestamp) {
        return timestamp > 0 ? timestamp : UNKNOWN_TIMESTAMP;
    }

    public static long parseInputMin(@Nullable String property) {
        if (property == null || "unknown".equals(property)) {
            return UNKNOWN_TIMESTAMP;
        }
        try {
            return normalizeInputTimestamp(Long.parseLong(property));
        } catch (NumberFormatException ignored) {
            // Telemetry from an unrecognized producer must not prevent a commit.
            return UNKNOWN_TIMESTAMP;
        }
    }
}
