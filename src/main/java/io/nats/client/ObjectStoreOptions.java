// Copyright 2022-2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at:
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package io.nats.client;

/**
 * The ObjectStoreOptions class specifies the general options for ObjectStore.
 * Options are created using the {@link ObjectStoreOptions.Builder Builder}.
 */
public class ObjectStoreOptions extends FeatureOptions {

    private final boolean cleanupOnFailedPut;

    private ObjectStoreOptions(Builder b) {
        super(b);
        cleanupOnFailedPut = b.cleanupOnFailedPut;
    }

    /**
     * Whether a put that fails purges the chunks it already published before it throws.
     * Defaults to true.
     * @return true if a failed put purges its chunks
     */
    public boolean isCleanupOnFailedPut() {
        return cleanupOnFailedPut;
    }

    /**
     * Creates a builder for the options.
     * @return the builder.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Creates a builder to copy the options.
     * @param oso an existing ObjectStoreOptions
     * @return an ObjectStoreOptions builder
     */
    public static Builder builder(ObjectStoreOptions oso) {
        return new ObjectStoreOptions.Builder(oso);
    }

    /**
     * Creates a builder to copy the options.
     * @param jso an existing JetStreamOptions
     * @return an ObjectStoreOptions builder
     */
    public static Builder builder(JetStreamOptions jso) {
        return new Builder().jetStreamOptions(jso);
    }

    /**
     * ObjectStoreOptions can be created using a Builder. The builder supports chaining and will
     * create a default set of options if no methods are calls.
     */
    public static class Builder extends FeatureOptions.Builder<Builder, ObjectStoreOptions> {

        private boolean cleanupOnFailedPut = true;

        @Override
        protected Builder getThis() {
            return this;
        }

        /**
         * Construct the builder
         */
        public Builder() {
            super();
        }

        /**
         * Construct the builder from existing options
         * @param oso the options
         */
        public Builder(ObjectStoreOptions oso) {
            super(oso);
            if (oso != null) {
                cleanupOnFailedPut = oso.cleanupOnFailedPut;
            }
        }

        /**
         * Sets whether a put that fails purges the chunks it already published before it throws.
         * Defaults to true.
         * <p>The purge is a JetStream API request to the bucket stream, so when the put failed because
         * the stream did not respond, the purge can wait up to another request timeout before the
         * original exception is thrown. With false, the put throws right away and the chunks of the
         * failed put stay in the stream; no object info refers to them, so the application is
         * responsible for purging them later.</p>
         * @param cleanupOnFailedPut false to skip the purge
         * @return the builder
         */
        public Builder cleanupOnFailedPut(boolean cleanupOnFailedPut) {
            this.cleanupOnFailedPut = cleanupOnFailedPut;
            return this;
        }

        /**
         * Builds the ObjectStore options.
         * @return ObjectStore options
         */
        public ObjectStoreOptions build() {
            return new ObjectStoreOptions(this);
        }
    }
}
