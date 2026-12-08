/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.processor.state;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.function.BiFunction;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MapDbProcessorStateTest extends ProcessorStateTest {

    @TempDir
    File temporaryFile;

    @BeforeEach
    public void setProcessorState() {
        this.processorState = new MapDbProcessorState<>(temporaryFile, "testDb", 16);
    }

    @ParameterizedTest
    @CsvSource({"198e989f6d0b6520,004a5b25092e8e6b", "3bcc93bd64e8c387,704f7231a3dc727f"})
    void iterate_single_segment_returns_every_key(final String firstKey, final String secondKey) {
        processorState.put(bytesOf(firstKey), new DataClass(firstKey, 1));
        processorState.put(bytesOf(secondKey), new DataClass(secondKey, 2));

        final List<String> values = processorState.iterate((key, value) -> value.stringVal, 1, 0);

        assertThat(values, containsInAnyOrder(firstKey, secondKey));
    }

    private static byte[] bytesOf(final String hex) {
        final byte[] bytes = new byte[hex.length() / 2];
        for (int index = 0; index < bytes.length; index++) {
            bytes[index] = (byte) Integer.parseInt(hex.substring(index * 2, index * 2 + 2), 16);
        }
        return bytes;
    }

    @Test
    void testIterateSegment() throws IOException {
        final byte[] key1 = new byte[]{-64, 0, -64, 0};
        final byte[] key2 = new byte[]{0};
        final byte[] key3 = new byte[]{64, 64, 64, 64};
        final byte[] key4 = new byte[]{126, 126, 126, 126};

        final DataClass data1 = new DataClass(UUID.randomUUID().toString(), random.nextInt());
        final DataClass data2 = new DataClass(UUID.randomUUID().toString(), random.nextInt());
        final DataClass data3 = new DataClass(UUID.randomUUID().toString(), random.nextInt());
        final DataClass data4 = new DataClass(UUID.randomUUID().toString(), random.nextInt());

        processorState.put(key3, data3);
        processorState.put(key4, data4);
        processorState.put(key1, data1);
        processorState.put(key2, data2);

        final List<String> values = processorState.iterate(new BiFunction<byte[], DataClass, String>() {
            @Override
            public String apply(byte[] bytes, DataClass s) {
                return s.stringVal;
            }
        }, 2, 0);

        final List<String> values2 = processorState.iterate(new BiFunction<byte[], DataClass, String>() {
            @Override
            public String apply(byte[] bytes, DataClass s) {
                return s.stringVal;
            }
        }, 2, 1);

        assertEquals(2, values.size());
        assertEquals(2, values2.size());
        assertTrue(values.containsAll(Arrays.asList(
                data1.stringVal,
                data2.stringVal
        )));
        assertTrue(values2.containsAll(Arrays.asList(
                data3.stringVal,
                data4.stringVal
        )));
    }

}
