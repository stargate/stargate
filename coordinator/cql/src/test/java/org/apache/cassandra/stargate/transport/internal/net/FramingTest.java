/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.stargate.transport.internal.net;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.zip.CRC32;
import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.lz4.LZ4Factory;
import org.apache.cassandra.stargate.transport.internal.net.FrameDecoder.Frame;
import org.junit.jupiter.api.Test;

public class FramingTest {
  @Test
  public void testLZ4FrameWithInconsistentUncompressedLengthIsRejected() {
    int declaredLength = 4096;
    byte[] payload = new byte[16]; // decodes to fewer bytes than the header declares

    ByteBuffer frame = lz4FrameWithDeclaredLength(payload, declaredLength);

    FrameDecoderLZ4 decoder = FrameDecoderLZ4.fast(GlobalBufferPoolAllocator.instance);
    Collection<Frame> out = new ArrayDeque<>();
    decoder.decode(out, ShareableBytes.wrap(frame));

    assertThat(out).hasSize(1);
    assertThat(out.iterator().next()).isInstanceOf(FrameDecoder.CorruptFrame.class);
  }

  private static ByteBuffer lz4FrameWithDeclaredLength(byte[] payload, int declaredLength) {
    int headerLength = 8;
    int trailerLength = 4;

    LZ4Compressor compressor = LZ4Factory.fastestInstance().fastCompressor();
    int maxOut = compressor.maxCompressedLength(payload.length);
    byte[] block = new byte[maxOut];
    int compressedLength = compressor.compress(payload, 0, payload.length, block, 0, maxOut);
    assertThat(compressedLength).isLessThan(declaredLength);

    int frameLength = headerLength + compressedLength + trailerLength;
    ByteBuffer frame =
        GlobalBufferPoolAllocator.instance.get(frameLength).order(ByteOrder.LITTLE_ENDIAN);

    long header5b = (compressedLength & 0x1FFFFL) | ((declaredLength & 0x1FFFFL) << 17);
    header5b |= 1L << 34; // isSelfContained
    long crc24 = Crc.crc24(header5b, 5) & 0xFFFFFF;
    frame.putLong(0, header5b | (crc24 << 40));

    frame.position(headerLength);
    frame.put(block, 0, compressedLength);

    CRC32 crc32 = Crc.crc32();
    crc32.update(block, 0, compressedLength);
    frame.putInt(headerLength + compressedLength, (int) crc32.getValue());

    frame.position(0);
    frame.limit(frameLength);
    return frame;
  }
}
