package org.kobol_lang.data.jdbc;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Encodes outbox headers without a vendor JSON library.
 *
 * <p>Each row is {@code base64(name):base64(value)} separated by a newline.
 * A colon is not part of the Base64 alphabet, so the separator is unambiguous.
 * Encoding keeps arbitrary header text, including newlines, safe to store.
 */
final class OutboxHeaderCodec {
    private OutboxHeaderCodec() {
    }

    static String encode(Map<String, String> headers) {
        if (headers == null || headers.isEmpty()) {
            return "";
        }
        Base64.Encoder encoder = Base64.getEncoder();
        StringBuilder text = new StringBuilder();
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            text.append(encode(encoder, entry.getKey()))
                .append(':')
                .append(encode(encoder, entry.getValue()))
                .append('\n');
        }
        return text.toString();
    }

    static Map<String, String> decode(String text) {
        if (text == null || text.isEmpty()) {
            return Collections.emptyMap();
        }
        Base64.Decoder decoder = Base64.getDecoder();
        Map<String, String> headers = new LinkedHashMap<String, String>();
        for (String line : text.split("\n")) {
            if (line.isEmpty()) {
                continue;
            }
            int separator = line.indexOf(':');
            if (separator < 0) {
                throw new IllegalStateException("Corrupt outbox header row");
            }
            String name = decode(decoder, line.substring(0, separator));
            String value = decode(decoder, line.substring(separator + 1));
            headers.put(name, value);
        }
        return Collections.unmodifiableMap(headers);
    }

    private static String encode(Base64.Encoder encoder, String value) {
        return encoder.encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(Base64.Decoder decoder, String value) {
        return new String(decoder.decode(value), StandardCharsets.UTF_8);
    }
}
