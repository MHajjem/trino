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
package io.trino.spi.cache;

import io.trino.spi.catalog.CatalogName;

public interface BlobCacheManager
{
    /**
     * Creates the cache used by the given catalog. Every {@link CacheKey} passed to the returned
     * {@link BlobCache} has the catalog name as its first component, so all of a catalog's entries
     * can be invalidated with the {@code [catalog]} key prefix.
     */
    BlobCache createBlobCache(CatalogName catalog);

    void drop(CatalogName catalog);

    void shutdown();
}
