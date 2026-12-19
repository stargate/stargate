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

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.CRC32;
import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.lz4.LZ4Factory;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.net.FrameEncoderCrc;
import org.apache.cassandra.stargate.transport.internal.net.FrameDecoder.Frame;
import org.apache.cassandra.utils.memory.BufferPool;
import org.apache.cassandra.utils.memory.BufferPools;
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

  @Test
  public void testCorruptHeaderSplitAcrossReads() {
    FrameDecoder decoder = FrameDecoderCrc.create(GlobalBufferPoolAllocator.instance);
    AtomicBoolean inactive = new AtomicBoolean();
    EmbeddedChannel channel = channel(decoder, inactive);
    List<FrameDecoder.Frame> frames = new ArrayList<>();
    decoder.activate(frames::add);

    ByteBuf frame = crcFrame();
    // flip a bit of the header CRC
    frame.setByte(4, frame.getByte(4) ^ 1);
    channel.writeInbound(copy(frame, 0, 3));
    channel.writeInbound(copy(frame, 3, frame.readableBytes() - 3));
    frame.release();

    assertThat(frames).hasSize(1);
    assertThat(frames.get(0)).isInstanceOf(FrameDecoder.CorruptFrame.class);

    channel.close();
    assertThat(inactive.get()).isTrue();
  }

  @Test
  public void testReadAfterDiscard() {
    BufferPool bufferPool = BufferPools.forNetworking();
    long usedBefore = bufferPool.usedSizeInBytes();
    CountingAllocator allocator = new CountingAllocator();
    FrameDecoder decoder = FrameDecoderCrc.create(allocator);
    AtomicBoolean inactive = new AtomicBoolean();
    EmbeddedChannel channel = channel(decoder, inactive);
    AtomicInteger delivered = new AtomicInteger();
    // consumes the first frame and stops, as a handler does after a fatal error in the frame's last
    // message
    decoder.activate(
        frame -> {
          delivered.incrementAndGet();
          ((FrameDecoder.IntactFrame) frame).consume();
          decoder.discard();
          return false;
        });

    ByteBuf first = crcFrame();
    ByteBuf second = crcFrame();
    // two reads in one read loop
    channel.writeInbound(
        copy(first, 0, first.readableBytes()), copy(second, 0, second.readableBytes()));
    first.release();
    second.release();

    assertThat(delivered.get()).isEqualTo(1);
    assertThat(bufferPool.usedSizeInBytes()).isLessThanOrEqualTo(usedBefore);
    channel.close();
    assertThat(inactive.get()).isTrue();
    assertThat(allocator.released.get()).isEqualTo(1);
  }

  @Test
  public void testDiscardAfterDeferredClose() throws IOException {
    CountingAllocator allocator = new CountingAllocator();
    FrameDecoder decoder = FrameDecoderCrc.create(allocator);
    EmbeddedChannel channel = channel(decoder, new AtomicBoolean());
    AtomicInteger deliveries = new AtomicInteger();
    // pauses on the first delivery, then discards on the next, as a handler does after a fatal
    // error
    decoder.activate(
        frame -> {
          if (deliveries.getAndIncrement() > 0) decoder.discard();
          return false;
        });

    ByteBuf frame = crcFrame();
    channel.writeInbound(copy(frame, 0, frame.readableBytes()));
    frame.release();
    channel.close();
    assertThat(allocator.released.get()).isEqualTo(0);

    decoder.reactivate();
    assertThat(allocator.released.get()).isEqualTo(1);
    assertThat(deliveries.get()).isEqualTo(2);
  }

  @Test
  public void testReactivateAfterDiscard() throws IOException {
    CountingAllocator allocator = new CountingAllocator();
    FrameDecoder decoder = FrameDecoderCrc.create(allocator);
    EmbeddedChannel channel = channel(decoder, new AtomicBoolean());
    decoder.activate(
        frame -> {
          ((FrameDecoder.IntactFrame) frame).consume();
          return false;
        });

    ByteBuf frame = crcFrame();
    channel.writeInbound(copy(frame, 0, frame.readableBytes()));
    frame.release();
    decoder.discard();
    channel.close();
    assertThat(allocator.released.get()).isEqualTo(1);

    decoder.reactivate();
    // stays inactive, as reactivating an active decoder throws
    decoder.reactivate();
    assertThat(allocator.released.get()).isEqualTo(1);
  }

  private static class CountingAllocator extends BufferPoolAllocator {
    final AtomicInteger released = new AtomicInteger();

    @Override
    void release() {
      released.incrementAndGet();
    }
  }

  private static EmbeddedChannel channel(FrameDecoder decoder, AtomicBoolean inactive) {
    return new EmbeddedChannel(
        decoder,
        new ChannelInboundHandlerAdapter() {
          @Override
          public void channelInactive(ChannelHandlerContext ctx) {
            inactive.set(true);
          }
        });
  }

  private static ByteBuf crcFrame() {
    FrameEncoder.Payload payload = FrameEncoderCrc.instance.allocator().allocate(true, 32);
    payload.buffer.put(new byte[32]);
    payload.finish();
    EmbeddedChannel encoder = new EmbeddedChannel(FrameEncoderCrc.instance);
    encoder.writeOutbound(payload);
    return encoder.readOutbound();
  }

  private static ByteBuf copy(ByteBuf from, int index, int length) {
    return GlobalBufferPoolAllocator.instance.directBuffer(length).writeBytes(from, index, length);
  }
}
