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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import org.apache.cassandra.net.FrameEncoderCrc;
import org.apache.cassandra.stargate.exceptions.InvalidRequestException;
import org.apache.cassandra.stargate.exceptions.OverloadedException;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.CqlTestChannel.HoldingConfigurator;
import org.apache.cassandra.stargate.transport.internal.messages.ErrorMessage;
import org.apache.cassandra.stargate.transport.internal.messages.StartupMessage;
import org.apache.cassandra.utils.memory.BufferPool;
import org.apache.cassandra.utils.memory.BufferPools;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class CQLConnectionTest {
  @BeforeEach
  public void setup() {
    CqlTestChannel.configure();
  }

  @Test
  public void errorFramePayloadIsHandedOffAndNotReleasedByHandler() {
    EmbeddedChannel channel =
        new EmbeddedChannel() {
          @Override
          protected SocketAddress remoteAddress0() {
            return new InetSocketAddress("127.0.0.1", 9042);
          }
        };
    BufferPool pool = BufferPools.forNetworking();
    long used = pool.usedSizeInBytes();
    channel
        .pipeline()
        .addLast(FrameEncoderCrc.instance)
        .addLast(
            ExceptionHandlers.postV5Handler(
                FrameEncoderCrc.instance.allocator(), ProtocolVersion.V5))
        .fireExceptionCaught(ProtocolException.toFatalException(new ProtocolException("boom")));

    // the written frame holds the payload's buffer until it is released
    ByteBuf frame = channel.readOutbound();
    assertThat(frame).isNotNull();
    assertThat(pool.usedSizeInBytes()).isGreaterThan(used);
    frame.release();
    assertThat(pool.usedSizeInBytes()).isEqualTo(used);
  }

  @Test
  public void testRecoverableEnvelopeDecodingErrors() throws Exception {
    // a request with an unknown opcode is answered with an error, and the next one is processed
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = startedChannel(configurator);
    double protocolExceptions = protocolExceptions();
    try {
      ByteBuffer invalid = CqlTestChannel.bytes(options(1, 10));
      invalid.put(4, (byte) 99);
      ByteBuffer valid = CqlTestChannel.bytes(options(2, 10));
      ByteBuffer frame = ByteBuffer.allocate(invalid.remaining() + valid.remaining());
      frame.put(invalid).put(valid).flip();
      channel.sendFrame(true, frame);

      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      ErrorMessage error = (ErrorMessage) responses.get(0);
      assertThat(error.getStreamId()).isEqualTo(1);
      assertThat(error.error)
          .isInstanceOf(ProtocolException.class)
          .hasMessageContaining("Unknown opcode 99");
      assertThat(configurator.held).hasSize(1);
      assertThat(configurator.held.peek().request.getStreamId()).isEqualTo(2);
      assertThat(channel.isOpen()).isTrue();
      assertThat(protocolExceptions()).isEqualTo(protocolExceptions + 1);
    } finally {
      configurator.releaseAll();
      channel.close();
    }
  }

  @Test
  public void testOverloadedV4RequestIsAnsweredWithOverloadedError() throws Exception {
    testOverloadedRequest(ProtocolVersion.V4);
  }

  @Test
  public void testOverloadedV5RequestIsAnsweredWithOverloadedError() throws Exception {
    testOverloadedRequest(ProtocolVersion.V5);
  }

  @Test
  public void testOversizedV4RequestIsAnsweredWithInvalidError() throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    try {
      assertThat(channel.startup(ProtocolVersion.V4).type).isEqualTo(Message.Type.READY);
      int bodyLength = TransportDescriptor.getNativeTransportMaxFrameSize();
      ByteBuf header = Unpooled.buffer(Envelope.Header.LENGTH);
      header.writeByte(ProtocolVersion.V4.asInt());
      header.writeByte(0);
      header.writeShort(5);
      header.writeByte(Message.Type.OPTIONS.opcode);
      header.writeInt(bodyLength);
      channel.writeInbound(header);

      byte[] chunk = new byte[64 * 1024];
      int remaining = bodyLength;
      while (remaining > 0) {
        int n = Math.min(remaining, chunk.length);
        channel.writeInbound(Unpooled.wrappedBuffer(chunk, 0, n));
        remaining -= n;
      }

      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      ErrorMessage error = (ErrorMessage) responses.get(0);
      assertThat(error.getStreamId()).isEqualTo(5);
      assertThat(error.error)
          .isInstanceOf(InvalidRequestException.class)
          .hasMessageContaining("Request is too big");
    } finally {
      channel.close();
    }
  }

  private void testOverloadedRequest(ProtocolVersion version) throws Exception {
    long endpointLimit = ClientResourceLimits.getEndpointLimit();
    int queueCapacity = TransportDescriptor.getNativeTransportReceiveQueueCapacityInBytes();
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = new CqlTestChannel(configurator);
    ClientResourceLimits.Allocator held =
        ClientResourceLimits.getAllocatorForEndpoint(CqlTestChannel.PEER);
    boolean allocated = false;
    try {
      // a V5 connection takes capacity from the endpoint once its own queue is full
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
      Map<String, String> options = CqlTestChannel.startupOptions();
      options.put(StartupMessage.THROW_ON_OVERLOAD, "1");
      assertThat(channel.startup(version, options).type).isEqualTo(Message.Type.READY);
      ClientResourceLimits.setEndpointLimit(150);
      held.allocate(100);
      allocated = true;
      Envelope request = options(1, 100, version);
      if (version.isGreaterOrEqualTo(ProtocolVersion.V5)) channel.send(request);
      else channel.sendUnframed(request);

      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      ErrorMessage error = (ErrorMessage) responses.get(0);
      assertThat(error.getStreamId()).isEqualTo(1);
      assertThat(error.error).isInstanceOf(OverloadedException.class);
      assertThat(configurator.held).isEmpty();
    } finally {
      if (allocated) held.release(100);
      held.release();
      ClientResourceLimits.setEndpointLimit(endpointLimit);
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(queueCapacity);
      configurator.releaseAll();
      channel.close();
    }
  }

  static double protocolExceptions() {
    return CqlTestChannel.METER_REGISTRY
        .get("cql.org.apache.cassandra.metrics.Client.ProtocolException")
        .counter()
        .count();
  }

  static CqlTestChannel startedChannel(PipelineConfigurator configurator) throws Exception {
    CqlTestChannel channel = new CqlTestChannel(configurator);
    assertThat(channel.startup(ProtocolVersion.V5).type).isEqualTo(Message.Type.READY);
    return channel;
  }

  static Envelope options(int streamId, int bodySize) {
    return options(streamId, bodySize, ProtocolVersion.V5);
  }

  static Envelope options(int streamId, int bodySize, ProtocolVersion version) {
    return Envelope.create(
        Message.Type.OPTIONS,
        streamId,
        version,
        EnumSet.noneOf(Envelope.Header.Flag.class),
        Unpooled.wrappedBuffer(new byte[bodySize]));
  }
}
