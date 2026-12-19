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
package org.apache.cassandra.stargate.transport.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.utils.memory.BufferPools;
import org.junit.jupiter.api.Test;

public class FlusherTest {
  @Test
  public void testFramedResponseAllocatesNoPayloadWhenChannelIsClosed() {
    EmbeddedChannel channel = new EmbeddedChannel();
    channel.close().syncUninterruptibly();

    Envelope request = envelope(ProtocolVersion.V5, 16);
    Envelope response = envelope(ProtocolVersion.V5, 1024);
    List<FrameEncoder.Payload> allocated = new ArrayList<>();

    Flusher flusher = Flusher.immediate(channel.eventLoop());
    flusher.enqueue(
        new Flusher.FlushItem.Framed(
            channel,
            response,
            request,
            recordingAllocator(allocated),
            item -> item.response.release()));
    flusher.run();

    assertThat(allocated).isEmpty();
    assertThat(response.body.refCnt()).isZero();

    request.release();
  }

  @Test
  public void testFramedPayloadIsReleasedWhenChannelClosesAfterStaging() {
    EmbeddedChannel channel = new EmbeddedChannel();

    Envelope request = envelope(ProtocolVersion.V5, 16);
    Envelope response = envelope(ProtocolVersion.V5, 1024);
    List<FrameEncoder.Payload> allocated = new ArrayList<>();
    long usedBefore = BufferPools.forNetworking().usedSizeInBytes();

    // the legacy flusher defers flushWrittenChannels(), so the response is staged in a FlushBuffer
    // while the channel is still open and its payload is only allocated once the channel has
    // already closed
    Flusher flusher = Flusher.legacy(channel.eventLoop());
    flusher.enqueue(
        new Flusher.FlushItem.Framed(
            channel,
            response,
            request,
            recordingAllocator(allocated),
            item -> item.response.release()));
    flusher.run();
    assertThat(response.body.refCnt()).isOne();
    assertThat(allocated).isEmpty();

    ChannelPromise closed = channel.newPromise();
    channel.unsafe().close(closed);
    closed.syncUninterruptibly();
    flusher.run();

    assertThat(allocated).hasSize(1);
    assertThat(response.body.refCnt()).isZero();
    assertThat(BufferPools.forNetworking().usedSizeInBytes()).isEqualTo(usedBefore);

    request.release();
  }

  private static Envelope envelope(ProtocolVersion version, int bodySize) {
    return Envelope.create(
        Message.Type.RESULT,
        1,
        version,
        EnumSet.noneOf(Envelope.Header.Flag.class),
        CBUtil.allocator.buffer(bodySize));
  }

  private static FrameEncoder.PayloadAllocator recordingAllocator(
      List<FrameEncoder.Payload> allocated) {
    return (boolean selfContained, int capacity) -> {
      FrameEncoder.Payload payload =
          FrameEncoder.PayloadAllocator.simple.allocate(selfContained, capacity);
      allocated.add(payload);
      return payload;
    };
  }
}
