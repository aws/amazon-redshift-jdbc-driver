package com.amazon.redshift.plugin.utils;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/**
 * Builds the credential cache keys used by the authentication plugins.
 * <p>
 * A cache key must identify the full set of connection parameters that determine which
 * credentials a connection receives. Two requirements follow from that:
 * <ul>
 *   <li>The encoding must be unambiguous. Concatenating values directly lets the boundary
 *       between two adjacent fields move, so {@code "ab" + "c"} and {@code "a" + "bc"} produce
 *       the same key. Each component is therefore length-prefixed, and the length rather than
 *       the content delimits the field.</li>
 *   <li>Key components may include secrets such as passwords, client secrets and assertions.
 *       The encoding is hashed so those values are not retained as map keys, and so the key
 *       stays a fixed size no matter how large the components are. Characters are digested as
 *       their UTF-16 code units rather than transcoded to a byte charset, because a charset
 *       conversion may substitute a replacement byte for input it cannot represent and so map
 *       two different values onto one key.</li>
 * </ul>
 */
public final class CacheKeyEncoder
{
    private static final String DIGEST_ALGORITHM = "SHA-256";

    /** Marks an absent component, which must not encode the same as an empty one. */
    private static final byte NULL_MARKER = 0;

    /** Marks a present component, so that no value can encode as an absent one. */
    private static final byte VALUE_MARKER = 1;

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private CacheKeyEncoder()
    {
    }

    /**
     * Encodes a provider's credential cache key from the three parts every plugin's key is made
     * of: the provider class, the parameters that determine which credentials it resolves, and
     * its plugin-specific contribution.
     * <p>
     * The class participates so that two plugins configured with the same parameters do not
     * share an entry. Note that each plugin base class supplies its own component list: the
     * encoding is shared, the components are not, so a component that matters to more than one
     * base class has to be added to each of them.
     *
     * @param provider          the provider the key is being built for.
     * @param components        the credential-determining components, which may contain null
     *                          entries.
     * @param pluginSpecificKey the provider's plugin-specific contribution to the key.
     * @return a fixed-length hexadecimal key.
     */
    public static String encodeProviderKey(Object provider, List<Object> components,
            String pluginSpecificKey)
    {
        List<Object> all = new ArrayList<Object>(components.size() + 2);

        all.add(provider.getClass().getName());
        all.addAll(components);
        all.add(pluginSpecificKey);

        return encode(all);
    }

    /**
     * Encodes the given components into a cache key.
     *
     * @param components the values that determine which credentials a connection receives.
     *                   Null entries are permitted and encode distinctly from empty strings.
     * @return a fixed-length hexadecimal key.
     */
    public static String encode(List<Object> components)
    {
        MessageDigest digest = newDigest();

        for (Object component : components)
        {
            if (component == null)
            {
                digest.update(NULL_MARKER);
                continue;
            }

            String value = String.valueOf(component);

            // The length is written first so that a value cannot absorb its neighbour, and is
            // written as a fixed-width count of characters so the count itself cannot be
            // confused with the characters that follow it.
            digest.update(VALUE_MARKER);
            updateWithInt(digest, value.length());

            // Each character contributes both of its bytes, rather than being transcoded to a
            // byte charset. A charset conversion is free to substitute a replacement byte for
            // input it cannot represent - an unpaired surrogate, for instance - which would let
            // two different values digest identically and defeat the point of the length prefix.
            for (int i = 0; i < value.length(); i++)
            {
                char c = value.charAt(i);
                digest.update((byte) (c >> 8));
                digest.update((byte) c);
            }
        }

        return toHex(digest.digest());
    }

    private static void updateWithInt(MessageDigest digest, int value)
    {
        digest.update((byte) (value >> 24));
        digest.update((byte) (value >> 16));
        digest.update((byte) (value >> 8));
        digest.update((byte) value);
    }

    private static MessageDigest newDigest()
    {
        try
        {
            return MessageDigest.getInstance(DIGEST_ALGORITHM);
        }
        catch (NoSuchAlgorithmException e)
        {
            // SHA-256 is required of every Java platform implementation.
            throw new IllegalStateException(DIGEST_ALGORITHM + " is not available", e);
        }
    }

    private static String toHex(byte[] bytes)
    {
        StringBuilder hex = new StringBuilder(bytes.length * 2);

        for (byte b : bytes)
        {
            hex.append(HEX[(b >> 4) & 0xF]).append(HEX[b & 0xF]);
        }

        return hex.toString();
    }
}
