/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.blob.cache.alluxio;

import alluxio.client.file.CacheContext;
import alluxio.client.file.URIStatus;
import alluxio.client.file.cache.CacheManager;
import alluxio.conf.AlluxioConfiguration;
import alluxio.wire.FileInfo;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.opentelemetry.api.trace.Tracer;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import jakarta.annotation.PreDestroy;

import java.io.IOException;

import static java.util.Objects.requireNonNull;

public class AlluxioCache
{
    private static final HashFunction HASH = Hashing.murmur3_128();

    private final Tracer tracer;
    private final DataSize pageSize;
    private final CacheManager cacheManager;
    private final AlluxioConfiguration config;

    @Inject
    public AlluxioCache(Tracer tracer, AlluxioCacheConfig config)
            throws IOException
    {
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.config = AlluxioConfigurationFactory.create(requireNonNull(config, "config is null"));
        this.pageSize = config.getCachePageSize();
        this.cacheManager = CacheManager.Factory.create(this.config);
    }

    public Blob get(CacheKey key, BlobSource source, AlluxioCacheStats statistics)
            throws IOException
    {
        requireNonNull(key, "key is null");
        requireNonNull(source, "source is null");
        URIStatus status = uriStatus(cacheIdentifier(key), source);
        CacheManager tracingCacheManager = new TracingCacheManager(tracer, key.toString(), pageSize, cacheManager);
        return new AlluxioBlob(tracer, source, key.toString(), status, tracingCacheManager, config, statistics);
    }

    /**
     * Hashes the key components with length framing, so distinct component lists can never
     * produce the same identifier regardless of the characters they contain.
     */
    @VisibleForTesting
    static String cacheIdentifier(CacheKey key)
    {
        Hasher hasher = HASH.newHasher();
        for (String component : key.components()) {
            hasher.putInt(component.length());
            hasher.putUnencodedChars(component);
        }
        return hasher.hash().toString();
    }

    // TODO: explicit invalidation is not implemented; entries are evicted by TTL and size limits.
    // Implementing this requires mapping a CacheKey back to the Alluxio PageIds stored for the blob
    // (see AlluxioInputHelper's PageId construction) and invoking CacheManager.delete for each,
    // which needs the source length that is not known at invalidation time.
    public void invalidate(CacheKey keyOrPrefix) {}

    @PreDestroy
    public void shutdown()
            throws Exception
    {
        cacheManager.close();
    }

    private static URIStatus uriStatus(String cacheIdentifier, BlobSource source)
            throws IOException
    {
        FileInfo info = new FileInfo()
                .setPath(source.toString())
                .setLength(source.length());
        return new URIStatus(info, CacheContext.defaults().setCacheIdentifier(cacheIdentifier));
    }
}
