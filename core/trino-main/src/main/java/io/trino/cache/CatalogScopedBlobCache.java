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
package io.trino.cache;

import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobCache;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;

import java.io.IOException;

import static java.util.Objects.requireNonNull;

/**
 * Prepends the catalog name to the head of every {@link CacheKey}, so catalogs sharing a
 * {@link io.trino.spi.cache.BlobCacheManager} never see each other's entries and a whole
 * catalog can be invalidated with the {@code [catalog]} key prefix.
 */
final class CatalogScopedBlobCache
        implements BlobCache
{
    private final BlobCache delegate;
    private final String catalog;

    CatalogScopedBlobCache(BlobCache delegate, String catalog)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.catalog = requireNonNull(catalog, "catalog is null");
    }

    @Override
    public Blob get(CacheKey key, BlobSource source)
            throws IOException
    {
        return delegate.get(key.withPrefix(catalog), source);
    }

    @Override
    public void invalidate(CacheKey keyOrPrefix)
    {
        delegate.invalidate(keyOrPrefix.withPrefix(catalog));
    }
}
