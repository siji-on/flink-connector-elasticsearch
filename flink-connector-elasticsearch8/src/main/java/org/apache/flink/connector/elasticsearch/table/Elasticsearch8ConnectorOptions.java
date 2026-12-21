/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.flink.connector.elasticsearch.table;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.DescribedEnum;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.description.InlineElement;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.types.RowKind;

import java.time.Duration;
import java.util.List;

import static org.apache.flink.configuration.description.TextElement.text;

/**
 * Base options for the Elasticsearch connector. Needs to be public so that the {@link
 * org.apache.flink.table.api.TableDescriptor} can access it.
 */
@PublicEvolving
public class Elasticsearch8ConnectorOptions {

    Elasticsearch8ConnectorOptions() {}

    public static final ConfigOption<List<String>> HOSTS_OPTION =
            ConfigOptions.key("hosts")
                    .stringType()
                    .asList()
                    .noDefaultValue()
                    .withDescription("Elasticsearch hosts to connect to.");

    public static final ConfigOption<String> INDEX_OPTION =
            ConfigOptions.key("index")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Elasticsearch index for every record.");

    public static final ConfigOption<String> PASSWORD_OPTION =
            ConfigOptions.key("password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Password used to connect to Elasticsearch instance.");

    public static final ConfigOption<String> USERNAME_OPTION =
            ConfigOptions.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Username used to connect to Elasticsearch instance.");

    public static final ConfigOption<String> KEY_DELIMITER_OPTION =
            ConfigOptions.key("document-id.key-delimiter")
                    .stringType()
                    .defaultValue("_")
                    .withDescription(
                            "Delimiter for composite keys e.g., \"$\" would result in IDs \"KEY1$KEY2$KEY3\".");

    public static final ConfigOption<Integer> BULK_FLUSH_MAX_ACTIONS_OPTION =
            ConfigOptions.key("sink.bulk-flush.max-actions")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Maximum number of actions for each bulk request.");

    public static final ConfigOption<Integer> BULK_FLUSH_MAX_BUFFERED_ACTIONS_OPTION =
            ConfigOptions.key("sink.bulk-flush.max-buffered-actions")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum buffer length for actions");

    public static final ConfigOption<Integer> BULK_FLUSH_MAX_IN_FLIGHT_ACTIONS_OPTION =
            ConfigOptions.key("sink.bulk-flush.max-in-flight-actions")
                    .intType()
                    .defaultValue(50)
                    .withDescription(
                            "Threshold for uncompleted actions before blocking new write actions.");

    public static final ConfigOption<MemorySize> BULK_FLUSH_MAX_SIZE_OPTION =
            ConfigOptions.key("sink.bulk-flush.max-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("2mb"))
                    .withDescription("Maximum size of buffered actions per bulk request");

    public static final ConfigOption<Duration> BULK_FLUSH_INTERVAL_OPTION =
            ConfigOptions.key("sink.bulk-flush.interval")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(1))
                    .withDescription("Bulk flush interval");

    // ------------------------------------------------------------------------
    // Options of the legacy (SinkFunction based) Elasticsearch table connectors. They are accepted
    // so that existing DDLs keep working, but they have no effect on the async sink: it always
    // flushes its buffer on checkpoint and retries failed bulk items with its own policy.
    // ------------------------------------------------------------------------

    public static final ConfigOption<Boolean> FLUSH_ON_CHECKPOINT_OPTION =
            ConfigOptions.key("sink.flush-on-checkpoint")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Accepted for compatibility with the legacy connector. The async sink "
                                    + "always flushes buffered actions on checkpoint; 'false' is ignored.");

    public static final ConfigOption<String> BULK_FLUSH_BACKOFF_STRATEGY_OPTION =
            ConfigOptions.key("sink.bulk-flush.backoff.strategy")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Accepted for compatibility with the legacy connector and ignored. "
                                    + "Failed bulk items are retried by the async sink.");

    public static final ConfigOption<Integer> BULK_FLUSH_BACKOFF_MAX_RETRIES_OPTION =
            ConfigOptions.key("sink.bulk-flush.backoff.max-retries")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Accepted for compatibility with the legacy connector and ignored.");

    public static final ConfigOption<Duration> BULK_FLUSH_BACKOFF_DELAY_OPTION =
            ConfigOptions.key("sink.bulk-flush.backoff.delay")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "Accepted for compatibility with the legacy connector and ignored.");

    public static final ConfigOption<Integer> RETRY_ON_CONFLICT_OPTION =
            ConfigOptions.key("retry-on-conflict")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "Accepted for compatibility with the legacy connector and ignored. "
                                    + "An update rejected with a version conflict is a failed bulk "
                                    + "item, which the async sink retries.");

    public static final ConfigOption<String> CONNECTION_PATH_PREFIX_OPTION =
            ConfigOptions.key("connection.path-prefix")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Prefix string to be added to every REST communication.");

    public static final ConfigOption<Duration> CONNECTION_REQUEST_TIMEOUT =
            ConfigOptions.key("connection.request-timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The timeout for requesting a connection from the connection manager.");

    public static final ConfigOption<Duration> CONNECTION_TIMEOUT =
            ConfigOptions.key("connection.timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription("The timeout for establishing a connection.");

    public static final ConfigOption<Duration> SOCKET_TIMEOUT =
            ConfigOptions.key("socket.timeout")
                    .durationType()
                    .noDefaultValue()
                    .withDescription(
                            "The socket timeout (SO_TIMEOUT) for waiting for data or, put differently,"
                                    + "a maximum period inactivity between two consecutive data packets.");

    public static final ConfigOption<String> SSL_CERTIFICATE_FINGERPRINT =
            ConfigOptions.key("ssl.certificate-fingerprint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The HTTP CA certificate SHA-256 fingerprint used to verify the HTTPS connection.");

    public static final ConfigOption<String> FORMAT_OPTION =
            ConfigOptions.key("format")
                    .stringType()
                    .defaultValue("json")
                    .withDescription(
                            "The format must produce a valid JSON document. "
                                    + "Please refer to the documentation on formats for more details.");

    public static final ConfigOption<DeliveryGuarantee> DELIVERY_GUARANTEE_OPTION =
            ConfigOptions.key("sink.delivery-guarantee")
                    .enumType(DeliveryGuarantee.class)
                    .defaultValue(DeliveryGuarantee.AT_LEAST_ONCE)
                    .withDescription("Optional delivery guarantee when committing.");

    public static final ConfigOption<DeleteStrategy> DELETE_STRATEGY_OPTION =
            ConfigOptions.key("sink.delete-strategy")
                    .enumType(DeleteStrategy.class)
                    .defaultValue(DeleteStrategy.DELETE_ROW_ON_PK)
                    .withDescription(
                            "How retraction rows (UPDATE_BEFORE and DELETE) are written to Elasticsearch.");

    /**
     * Strategy for handling retraction rows (UPDATE_BEFORE / DELETE).
     *
     * <p>The names and semantics follow the {@code sink.delete-strategy} option of the Alibaba
     * Ververica Elasticsearch connector so that existing table definitions can be migrated
     * unchanged.
     */
    @PublicEvolving
    public enum DeleteStrategy implements DescribedEnum {
        IGNORE_DELETE(
                true,
                true,
                "Drop UPDATE_BEFORE and DELETE rows. Documents are never deleted from Elasticsearch."),
        DELETE_ROW_ON_PK(
                true,
                false,
                "Drop UPDATE_BEFORE rows and delete the document identified by the primary key on DELETE rows."),
        NON_PK_FIELD_TO_NULL(
                true,
                false,
                "Drop UPDATE_BEFORE rows. On DELETE rows keep the document and set every non primary key field to null."),
        CHANGELOG_STANDARD(
                false,
                false,
                "Follow the changelog literally: delete the document on both UPDATE_BEFORE and DELETE rows.");

        private final boolean ignoreUpdateBefore;
        private final boolean ignoreDelete;
        private final String description;

        DeleteStrategy(boolean ignoreUpdateBefore, boolean ignoreDelete, String description) {
            this.ignoreUpdateBefore = ignoreUpdateBefore;
            this.ignoreDelete = ignoreDelete;
            this.description = description;
        }

        public boolean isIgnoreUpdateBefore() {
            return ignoreUpdateBefore;
        }

        public boolean isIgnoreDelete() {
            return ignoreDelete;
        }

        /** Whether rows of the given kind are dropped before they reach Elasticsearch. */
        public boolean ignores(RowKind kind) {
            switch (kind) {
                case UPDATE_BEFORE:
                    return ignoreUpdateBefore;
                case DELETE:
                    return ignoreDelete;
                default:
                    return false;
            }
        }

        @Override
        public InlineElement getDescription() {
            return text(description);
        }
    }

    // --- Lookup / vector search options ----------------------------------------------------

    public static final ConfigOption<Integer> MAX_RETRIES =
            ConfigOptions.key("max-retries")
                    .intType()
                    .defaultValue(3)
                    .withFallbackKeys("lookup.max-retries")
                    .withDescription(
                            "The maximum allowed retries if a lookup/search operation fails.");

    public static final ConfigOption<Integer> NUM_CANDIDATES =
            ConfigOptions.key("vector-search.num-candidates")
                    .intType()
                    .defaultValue(100)
                    .withDescription(
                            "The number of candidate neighbors considered for each shard during the vector search.");
}
