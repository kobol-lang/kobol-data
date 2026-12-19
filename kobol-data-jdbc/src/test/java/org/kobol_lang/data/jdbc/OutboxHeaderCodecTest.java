package org.kobol_lang.data.jdbc;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutboxHeaderCodecTest {

    @Test
    void roundTripsEmptyAndArbitraryHeaderText() {
        assertTrue(OutboxHeaderCodec.decode(OutboxHeaderCodec.encode(Collections.emptyMap())).isEmpty());

        Map<String, String> headers = new LinkedHashMap<String, String>();
        headers.put("trace:id", "line one\nline two");
        headers.put("unicode", "café");
        headers.put("padded", "a");

        Map<String, String> decoded = OutboxHeaderCodec.decode(OutboxHeaderCodec.encode(headers));

        assertEquals(headers, decoded);
    }
}
