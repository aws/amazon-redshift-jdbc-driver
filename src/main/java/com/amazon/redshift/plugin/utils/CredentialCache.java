package com.amazon.redshift.plugin.utils;

import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * Storage for the credential caches held by the authentication plugins.
 * <p>
 * These caches live for as long as the driver is loaded and are shared by every connection it
 * serves, so they need two properties that a plain map does not give:
 * <ul>
 *   <li><b>A bound.</b> An entry is kept per distinct set of credential-determining
 *       parameters. An application that connects on behalf of many end users therefore
 *       produces many entries, and without a bound none of them is ever released. Entries are
 *       evicted least-recently-used once the bound is reached. Callers that store through
 *       {@link #store} also discard entries that have already expired; callers that put
 *       directly reclaim an expired entry only when the bound evicts it.</li>
 *   <li><b>Thread safety.</b> A plugin instance is created per connection, so synchronizing on
 *       the instance does not serialize access to a cache shared between connections.</li>
 * </ul>
 */
public final class CredentialCache
{
    /**
     * Maximum number of entries held per cache. Entries are small, and the least-recently-used
     * order keeps a working set of this size available to an application serving many distinct
     * end users while the cache stays bounded.
     */
    static final int MAX_ENTRIES = 256;

    private CredentialCache()
    {
    }

    /**
     * Creates a bounded, least-recently-used, synchronized cache.
     *
     * @param <V> the cached value type.
     * @return a map safe for concurrent use. Compound operations must synchronize on the
     *         returned instance.
     */
    public static <V> Map<String, V> create()
    {
        Map<String, V> lru = new LinkedHashMap<String, V>(16, 0.75f, true)
        {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, V> eldest)
            {
                return size() > MAX_ENTRIES;
            }
        };

        return Collections.synchronizedMap(lru);
    }

    /**
     * Stores an entry, first discarding any entry that has expired.
     * <p>
     * Expired entries would otherwise be retained until evicted by the size bound, since a
     * lookup that finds one replaces it only for its own key.
     *
     * @param cache     the cache to store into.
     * @param key       the cache key.
     * @param value     the value to store.
     * @param isExpired tests whether a cached value has expired.
     * @param <V>       the cached value type.
     */
    public static <V> void store(Map<String, V> cache, String key, V value, Predicate<V> isExpired)
    {
        synchronized (cache)
        {
            Iterator<Map.Entry<String, V>> entries = cache.entrySet().iterator();
            while (entries.hasNext())
            {
                Map.Entry<String, V> entry = entries.next();
                if (!Objects.equals(key, entry.getKey()) && isExpired.test(entry.getValue()))
                {
                    entries.remove();
                }
            }

            cache.put(key, value);
        }
    }
}
