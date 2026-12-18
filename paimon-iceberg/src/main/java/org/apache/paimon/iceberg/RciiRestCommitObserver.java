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

package org.apache.paimon.iceberg;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.manifest.RciiCommitLag;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.rest.HTTPClient;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.function.ObjLongConsumer;

/** Observes the synchronous update-table POST, before any table-operation reconciliation. */
final class RciiRestCommitObserver {
    private static final Logger LOG = LoggerFactory.getLogger(RciiRestCommitObserver.class);

    private final ObjLongConsumer<Boolean> reporter;
    private final ThreadLocal<Long> inputMin = new ThreadLocal<>();

    RciiRestCommitObserver(ObjLongConsumer<Boolean> reporter) {
        this.reporter = reporter;
    }

    @Nullable
    @SuppressWarnings("unchecked")
    static RciiRestCommitObserver create(Identifier identifier) {
        try {
            String className = RciiCommitLag.reporterClassName();
            if (className == null) {
                return null;
            }
            ClassLoader loader = Thread.currentThread().getContextClassLoader();
            ObjLongConsumer<Boolean> reporter =
                    (ObjLongConsumer<Boolean>)
                            Class.forName(className, true, loader)
                                    .asSubclass(ObjLongConsumer.class)
                                    .getConstructor(String.class, String.class)
                                    .newInstance(
                                            identifier.getDatabaseName(),
                                            identifier.getTableName());
            return new RciiRestCommitObserver(reporter);
        } catch (Throwable failure) {
            LOG.warn("Disabling REST commit lag reporting for " + identifier, failure);
            return null;
        }
    }

    RESTClient buildClient(Map<String, String> properties) {
        return decorate(
                HTTPClient.builder(properties)
                        .uri(properties.get(CatalogProperties.URI))
                        .withHeaders(RESTUtil.extractPrefixMap(properties, "header."))
                        .build());
    }

    void commit(
            TableOperations operations,
            TableMetadata base,
            TableMetadata updated,
            @Nullable Snapshot candidate) {
        Map<String, String> summary = candidate == null ? null : candidate.summary();
        long minimum =
                RciiCommitLag.parseInputMin(
                        summary == null ? null : summary.get(RciiCommitLag.INPUT_MIN_MS));
        Long previous = inputMin.get();
        if (minimum == RciiCommitLag.UNKNOWN_TIMESTAMP) {
            inputMin.remove();
        } else {
            inputMin.set(minimum);
        }
        try {
            operations.commit(base, updated);
        } finally {
            if (previous == null) {
                inputMin.remove();
            } else {
                inputMin.set(previous);
            }
        }
    }

    // Invoke the runtime interface method on the delegate: the deployed Iceberg version has
    // additional default overloads that are not present on Paimon's compile classpath.
    RESTClient decorate(RESTClient delegate) {
        return (RESTClient)
                Proxy.newProxyInstance(
                        RESTClient.class.getClassLoader(),
                        new Class<?>[] {RESTClient.class},
                        (proxy, method, args) -> {
                            String name = method.getName();
                            if (method.getDeclaringClass() == Object.class
                                    && name.equals("equals")) {
                                return proxy == args[0];
                            }
                            Long minimum =
                                    name.equals("post") && args[1] instanceof UpdateTableRequest
                                            ? inputMin.get()
                                            : null;
                            Object result;
                            try {
                                result = method.invoke(delegate, args);
                            } catch (InvocationTargetException e) {
                                if (minimum != null) {
                                    report(false, System.currentTimeMillis() - minimum);
                                }
                                throw e.getCause();
                            }
                            if (minimum != null) {
                                report(true, System.currentTimeMillis() - minimum);
                            } else if (name.equals("withAuthSession")) {
                                return result == delegate ? proxy : decorate((RESTClient) result);
                            }
                            return result;
                        });
    }

    private void report(boolean success, long lagMillis) {
        try {
            reporter.accept(success, lagMillis);
        } catch (Throwable failure) {
            LOG.warn("Could not report REST commit lag", failure);
        }
    }
}
