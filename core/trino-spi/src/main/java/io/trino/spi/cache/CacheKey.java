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

import java.util.ArrayList;
import java.util.List;

/**
 * Hierarchical cache entry identifier composed of opaque components ordered from most general
 * to most specific (for example {@code [catalog, file identity, version]}). Components carry no
 * semantics for the cache: producers choose them so that entries that must be invalidated
 * together share a leading run of components, and {@link BlobCache#invalidate(CacheKey)} removes
 * every entry whose key {@link #startsWith starts with} the given components.
 */
public record CacheKey(List<String> components)
{
    public CacheKey
    {
        components = List.copyOf(components);
        if (components.isEmpty()) {
            throw new IllegalArgumentException("components is empty");
        }
    }

    public static CacheKey of(String... components)
    {
        return new CacheKey(List.of(components));
    }

    /**
     * Returns a new key with the given component prepended at the head.
     */
    public CacheKey withPrefix(String component)
    {
        List<String> prefixed = new ArrayList<>(components.size() + 1);
        prefixed.add(component);
        prefixed.addAll(components);
        return new CacheKey(prefixed);
    }

    public boolean startsWith(CacheKey prefix)
    {
        if (prefix.components.size() > components.size()) {
            return false;
        }
        return components.subList(0, prefix.components.size()).equals(prefix.components);
    }

    @Override
    public String toString()
    {
        return String.join("|", components);
    }
}
