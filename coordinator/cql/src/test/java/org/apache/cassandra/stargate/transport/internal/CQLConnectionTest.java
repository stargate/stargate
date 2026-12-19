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

import static org.apache.cassandra.stargate.transport.internal.CqlTestChannel.MAX_FRAMED_PAYLOAD_SIZE;
import static org.apache.cassandra.stargate.transport.internal.CqlTestChannel.PEER;
import static org.apache.cassandra.stargate.transport.internal.CqlTestChannel.bytes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PoolArenaMetric;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocatorMetric;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.ReferenceCountUtil;
import io.stargate.db.Result;
import io.stargate.db.schema.Column;
import io.stargate.db.schema.ImmutableColumn;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.cassandra.net.FrameEncoderCrc;
import org.apache.cassandra.net.ResourceLimits;
import org.apache.cassandra.stargate.config.EncryptionOptions;
import org.apache.cassandra.stargate.exceptions.InvalidRequestException;
import org.apache.cassandra.stargate.exceptions.OverloadedException;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.ServerError;
import org.apache.cassandra.stargate.transport.internal.CqlTestChannel.HoldingConfigurator;
import org.apache.cassandra.stargate.transport.internal.messages.ErrorMessage;
import org.apache.cassandra.stargate.transport.internal.messages.EventMessage;
import org.apache.cassandra.stargate.transport.internal.messages.ReadyMessage;
import org.apache.cassandra.stargate.transport.internal.messages.ResultMessage;
import org.apache.cassandra.stargate.transport.internal.messages.StartupMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.memory.BufferPool;
import org.apache.cassandra.utils.memory.BufferPools;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class CQLConnectionTest {
  private static final int LARGE_MESSAGE_SIZE = MAX_FRAMED_PAYLOAD_SIZE + 1024;
  private static final int HELD_REQUEST_SIZE = 1000;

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

  @Test
  public void releasesStartupAllocationWhenStartupIsRejected() throws Exception {
    // no other test connects from this address
    InetAddress peer = InetAddress.getByName("127.0.0.2");
    ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(peer);
    try {
      CqlTestChannel channel = new CqlTestChannel(peer, new HoldingConfigurator());
      Map<String, String> options = CqlTestChannel.startupOptions();
      options.put(StartupMessage.COMPRESSION, "unknown");
      assertThat(channel.startup(ProtocolVersion.V5, options)).isInstanceOf(ErrorMessage.class);
      channel.close();
      assertThat(allocator.endpointUsing()).isEqualTo(0);
      assertThat(allocator.globallyUsing()).isEqualTo(0);

      // releasing the last reference removes the allocator, so the next lookup creates a new one
      allocator.release();
      ClientResourceLimits.Allocator released = allocator;
      allocator = null;
      ClientResourceLimits.Allocator next = ClientResourceLimits.getAllocatorForEndpoint(peer);
      next.release();
      assertThat(next).isNotSameAs(released);
    } finally {
      if (allocator != null) allocator.release();
    }
  }

  @Test
  public void releasesStartupAllocationWhenResponseWriteFails() throws Exception {
    // no other test connects from this address
    InetAddress peer = InetAddress.getByName("127.0.0.3");
    ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(peer);
    try {
      CqlTestChannel channel = new CqlTestChannel(peer, new HoldingConfigurator());
      channel
          .pipeline()
          .addFirst(
              new ChannelOutboundHandlerAdapter() {
                @Override
                public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                  ReferenceCountUtil.release(msg);
                  promise.setFailure(new IOException("Connection reset by peer"));
                }
              });
      Envelope startup =
          new StartupMessage(CqlTestChannel.startupOptions()).encode(ProtocolVersion.V5);
      channel.sendUnframed(startup);

      assertThat(channel.isOpen()).isFalse();
      assertThat(allocator.endpointUsing()).isEqualTo(0);

      // releasing the last reference removes the allocator, so the next lookup creates a new one
      allocator.release();
      ClientResourceLimits.Allocator released = allocator;
      allocator = null;
      ClientResourceLimits.Allocator next = ClientResourceLimits.getAllocatorForEndpoint(peer);
      next.release();
      assertThat(next).isNotSameAs(released);
    } finally {
      if (allocator != null) allocator.release();
    }
  }

  @Test
  public void testEnvelopeBodyLongerThanFrame() throws Exception {
    // the body length of the envelope is one byte more than its frame holds
    testInvalidEnvelope(
        b -> b.putInt(5, b.getInt(5) + 1),
        100,
        "Invalid value for envelope header body length field");
  }

  @Test
  public void testInvalidEnvelopeHeaderWithBodyLongerThanFrame() throws Exception {
    testInvalidEnvelope(
        b -> {
          b.put(4, (byte) 99);
          b.putInt(5, Integer.MAX_VALUE);
        },
        100,
        "Unknown opcode 99");
  }

  @Test
  public void testUnknownOpcodeWithHighBitSet() throws Exception {
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = startedChannel(configurator);
    ByteBuffer bytes = bytes(options(1, 100));
    bytes.put(4, (byte) 0x80);
    channel.sendFrame(true, bytes);

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("Unknown opcode 128");
    assertThat(channel.isOpen()).isTrue();
    channel.close();
  }

  @Test
  public void testIncompleteEnvelopeHeader() throws Exception {
    CqlTestChannel channel = startedChannel(new HoldingConfigurator());
    channel.sendFrame(true, ByteBuffer.wrap(new byte[] {5, 0, 0, 1, 5}));
    assertFatalError(channel, "Incomplete envelope header");
  }

  @Test
  public void testEnvelopeBodyShorterThanFirstFrameOfLargeMessage() throws Exception {
    // the envelope ends within the first of its two frames
    testInvalidEnvelope(b -> b.putInt(5, 100), LARGE_MESSAGE_SIZE, "its first frame holds");
  }

  @Test
  public void testEnvelopeBodyShorterThanFramesOfLargeMessage() throws Exception {
    // the envelope ends one byte before the end of its second and last frame
    testInvalidEnvelope(
        b -> b.putInt(5, b.getInt(5) - 1),
        LARGE_MESSAGE_SIZE,
        "Invalid frame of a multi-frame envelope");
  }

  @Test
  public void testLargeMessageWaitsForCapacityWithoutThrowOnOverload() throws Exception {
    long endpointLimit = ClientResourceLimits.getEndpointLimit();
    int queueCapacity = TransportDescriptor.getNativeTransportReceiveQueueCapacityInBytes();
    // a V5 connection takes capacity from the endpoint once its own queue is full
    TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = startedChannel(configurator);
    ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(PEER);
    try {
      channel.send(options(1, HELD_REQUEST_SIZE));
      CqlTestChannel.Held held = configurator.held.poll();
      assertThat(held).isNotNull();

      // the large request fits within the endpoint limit only once the held request is released
      ClientResourceLimits.setEndpointLimit(LARGE_MESSAGE_SIZE + HELD_REQUEST_SIZE / 2);
      channel.send(options(2, LARGE_MESSAGE_SIZE));
      assertThat(configurator.held).isEmpty();
      assertThat(allocator.endpointUsing()).isEqualTo(HELD_REQUEST_SIZE);

      held.release();
      channel.runPendingTasks();
      CqlTestChannel.Held large = configurator.held.poll();
      assertThat(large).isNotNull();
      assertThat(large.request.getStreamId()).isEqualTo(2);
      assertThat(allocator.endpointUsing()).isEqualTo(LARGE_MESSAGE_SIZE);
      large.release();
      assertThat(allocator.endpointUsing()).isEqualTo(0);
      assertThat(channel.responses()).isEmpty();
    } finally {
      ClientResourceLimits.setEndpointLimit(endpointLimit);
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(queueCapacity);
      configurator.releaseAll();
      channel.close();
      allocator.release();
    }
  }

  @Test
  public void testTooBigLargeMessageIsRejected() throws Exception {
    long maxMessageSize = TransportDescriptor.getNativeTransportMaxMessageSizeInBytes();
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = startedChannel(configurator);
    ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(PEER);
    try {
      TransportDescriptor.setNativeTransportMaxMessageSizeInBytes(LARGE_MESSAGE_SIZE - 1);
      channel.send(options(2, LARGE_MESSAGE_SIZE));

      assertThat(configurator.held).isEmpty();
      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      ErrorMessage error = (ErrorMessage) responses.get(0);
      assertThat(error.getStreamId()).isEqualTo(2);
      assertThat(error.error).isInstanceOf(InvalidRequestException.class);
      assertThat(error.error.getMessage())
          .contains("exceeds allowed maximum of " + (LARGE_MESSAGE_SIZE - 1));
      assertThat(allocator.endpointUsing()).isEqualTo(0);
      assertThat(channel.isOpen()).isTrue();
    } finally {
      TransportDescriptor.setNativeTransportMaxMessageSizeInBytes(maxMessageSize);
      configurator.releaseAll();
      channel.close();
      allocator.release();
    }
  }

  @Test
  public void testLargeMessageOverloadedOnBytesInFlightReleasesNoCapacity() throws Exception {
    int queueCapacity = TransportDescriptor.getNativeTransportReceiveQueueCapacityInBytes();
    TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = new CqlTestChannel(configurator);
    ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(PEER);
    ResourceLimits.Limit endpoint =
        new ClientResourceLimits.ResourceProvider.Default(allocator).endpointLimit();
    long endpointLimit = endpoint.limit();
    try {
      Map<String, String> options = CqlTestChannel.startupOptions();
      options.put(StartupMessage.THROW_ON_OVERLOAD, "1");
      assertThat(channel.startup(ProtocolVersion.V5, options).type).isEqualTo(Message.Type.READY);
      channel.send(options(1, HELD_REQUEST_SIZE));
      CqlTestChannel.Held held = configurator.held.poll();
      assertThat(held).isNotNull();

      endpoint.setLimit(HELD_REQUEST_SIZE + 1);
      channel.send(options(2, LARGE_MESSAGE_SIZE));
      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      assertThat(((ErrorMessage) responses.get(0)).error).isInstanceOf(OverloadedException.class);
      assertThat(allocator.endpointUsing()).isEqualTo(HELD_REQUEST_SIZE);

      held.release();
      assertThat(allocator.endpointUsing()).isEqualTo(0);
    } finally {
      endpoint.setLimit(endpointLimit);
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(queueCapacity);
      configurator.releaseAll();
      channel.close();
      allocator.release();
    }
  }

  @Test
  public void releaseLargeMessageBuffers() throws Exception {
    releaseLargeMessageBuffers(false);
    releaseLargeMessageBuffers(true);
  }

  private void releaseLargeMessageBuffers(boolean lz4) throws Exception {
    BufferPool bufferPool = BufferPools.forNetworking();
    long initialUsedSize = bufferPool.usedSizeInBytes();
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = new CqlTestChannel(configurator);
    try {
      Map<String, String> options = CqlTestChannel.startupOptions();
      if (lz4) options.put(StartupMessage.COMPRESSION, "lz4");
      assertThat(channel.startup(ProtocolVersion.V5, options).type).isEqualTo(Message.Type.READY);
      for (int i = 0; i < 8; i++) channel.send(options(i, MAX_FRAMED_PAYLOAD_SIZE * 3 / 2));
      assertThat(configurator.held).hasSize(8);
      configurator.releaseAll();
      assertThat(bufferPool.usedSizeInBytes()).isLessThanOrEqualTo(initialUsedSize);
    } finally {
      configurator.releaseAll();
      channel.close();
    }
  }

  @Test
  public void releaseMalformedLargeMessageBuffers() throws Exception {
    releaseMalformedLargeMessageBuffers(false);
    releaseMalformedLargeMessageBuffers(true);
  }

  private void releaseMalformedLargeMessageBuffers(boolean lz4) throws Exception {
    BufferPool bufferPool = BufferPools.forNetworking();
    long initialUsedSize = bufferPool.usedSizeInBytes();
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = new CqlTestChannel(configurator);
    try {
      Map<String, String> options = CqlTestChannel.startupOptions();
      if (lz4) options.put(StartupMessage.COMPRESSION, "lz4");
      assertThat(channel.startup(ProtocolVersion.V5, options).type).isEqualTo(Message.Type.READY);
      // the body of a QUERY that can't be decoded
      byte[] body = new byte[MAX_FRAMED_PAYLOAD_SIZE * 3 / 2];
      Arrays.fill(body, (byte) 0xFF);
      channel.send(
          Envelope.create(
              Message.Type.QUERY,
              1,
              ProtocolVersion.V5,
              EnumSet.noneOf(Envelope.Header.Flag.class),
              Unpooled.wrappedBuffer(body)));

      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      assertThat(responses.get(0)).isInstanceOf(ErrorMessage.class);
      assertThat(configurator.held).isEmpty();
      assertThat(bufferPool.usedSizeInBytes()).isLessThanOrEqualTo(initialUsedSize);
    } finally {
      configurator.releaseAll();
      channel.close();
    }
  }

  @Test
  public void testIncompleteUnsupportedVersionClosesPreV5WithoutResponse() throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    channel.writeInbound(Unpooled.wrappedBuffer(new byte[] {1, 0, 0x07, 0x01, 0, 0, 0}));
    channel.runPendingTasks();

    assertThat(channel.responses()).isEmpty();
    assertThat(channel.isOpen()).isFalse();
  }

  @Test
  public void testUnknownStreamErrorClosesV5ConnectionAfterErrorFrame() throws Exception {
    CqlTestChannel channel = startedChannel(new HoldingConfigurator());
    channel.pipeline().fireExceptionCaught(new ProtocolException("Unknown stream failure"));
    channel.runPendingTasks();

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(0);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("Unknown stream failure");
    assertThat(channel.isOpen()).isFalse();
  }

  @Test
  public void testMalformedStartupDecodeErrorIsAnsweredOnItsStream() throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    // STARTUP with truncated string-map body (declares 1 entry but provides no bytes)
    ByteBuf body = Unpooled.buffer(2).writeShort(1);
    channel.sendUnframed(
        Envelope.create(
            Message.Type.STARTUP,
            15,
            ProtocolVersion.V4,
            EnumSet.noneOf(Envelope.Header.Flag.class),
            body));

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(15);
    assertThat(((ErrorMessage) responses.get(0)).error).isInstanceOf(ProtocolException.class);
    channel.close();
  }

  @Test
  public void testV4DecompressionErrorIsAnsweredOnItsStream() throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    Map<String, String> options = CqlTestChannel.startupOptions();
    options.put(StartupMessage.COMPRESSION, "lz4");
    assertThat(channel.startup(ProtocolVersion.V4, options).type).isEqualTo(Message.Type.READY);

    // LZ4 compressed body declaring negative uncompressed length
    ByteBuf body = Unpooled.buffer(8).writeInt(0x80000000).writeInt(0);
    channel.sendUnframed(
        Envelope.create(
            Message.Type.OPTIONS,
            17,
            ProtocolVersion.V4,
            EnumSet.of(Envelope.Header.Flag.COMPRESSED),
            body));

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(17);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("Invalid uncompressed frame length");
    channel.close();
  }

  @Test
  public void testUnexpectedMessageDuringSetupIsAnsweredOnItsStream() throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    channel.sendUnframed(
        Envelope.create(
            Message.Type.REGISTER,
            3,
            ProtocolVersion.V4,
            EnumSet.noneOf(Envelope.Header.Flag.class),
            Unpooled.EMPTY_BUFFER));

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(3);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .hasMessageContaining("expecting STARTUP or OPTIONS");
    assertThat(channel.isOpen()).isFalse();
  }

  @Test
  public void testRefusedStartupIsAnsweredOnItsStream() throws Exception {
    testRefusedStartup(ProtocolVersion.V4);
    testRefusedStartup(ProtocolVersion.V5);
  }

  private void testRefusedStartup(ProtocolVersion version) throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    double protocolExceptions = protocolExceptions();
    Map<String, String> options = CqlTestChannel.startupOptions();
    options.put(StartupMessage.COMPRESSION, "unknown");
    StartupMessage startup = new StartupMessage(options);
    startup.setStreamId(1);
    channel.sendUnframed(startup.encode(version));

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(1);
    assertThat(((ErrorMessage) responses.get(0)).error).isInstanceOf(ProtocolException.class);
    assertThat(protocolExceptions()).isEqualTo(protocolExceptions + 1);

    // the connection stays open for another STARTUP
    assertThat(channel.startup(version).type).isEqualTo(Message.Type.READY);
    channel.close();
  }

  @Test
  public void testUnrecoverableEnvelopeDecodingErrorInLargeMessage() throws Exception {
    // an error in the envelope header of a large message is fatal, and answered on its stream
    CqlTestChannel channel = startedChannel(new HoldingConfigurator());
    ByteBuffer bytes = bytes(options(7, LARGE_MESSAGE_SIZE));
    bytes.put(4, (byte) 99);
    ByteBuffer first = bytes.duplicate();
    first.limit(MAX_FRAMED_PAYLOAD_SIZE);
    channel.sendFrame(false, first);

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(7);
    assertThat(((ErrorMessage) responses.get(0)).error).hasMessageContaining("Unknown opcode 99");
    assertThat(channel.isOpen()).isFalse();
  }

  @Test
  public void testOverlongColumnAliasIsAnsweredWithServerError() throws Exception {
    testOverlongColumnAlias(ProtocolVersion.V4);
    testOverlongColumnAlias(ProtocolVersion.V5);
  }

  private void testOverlongColumnAlias(ProtocolVersion version) throws Exception {
    // 40,000 UTF-16 chars (<= 65535), 80,000 UTF-8 bytes (> 65535)
    String longAlias = "\uD83D\uDE00".repeat(20_000);
    Column column =
        ImmutableColumn.builder()
            .keyspace("ks")
            .table("tbl")
            .name(longAlias)
            .type(Column.Type.Text)
            .kind(Column.Kind.Regular)
            .build();
    Result.Rows rows =
        new Result.Rows(
            Collections.emptyList(),
            new Result.ResultMetadata(
                EnumSet.of(Result.Flag.GLOBAL_TABLES_SPEC),
                Collections.singletonList(column),
                null,
                null));
    AtomicBoolean sendOverlong = new AtomicBoolean(true);
    PipelineConfigurator configurator =
        new PipelineConfigurator(
            false,
            false,
            false,
            EncryptionOptions.TlsEncryptionPolicy.UNENCRYPTED,
            () -> v -> true) {
          @Override
          protected Message.Decoder<Message.Request> messageDecoder() {
            return new Message.Decoder<Message.Request>() {
              @Override
              Message.Request decode(Channel channel, Envelope source) {
                Message.Request req =
                    new Message.Request(Message.Type.OPTIONS) {
                      @Override
                      protected CompletableFuture<? extends Response> execute(
                          long queryStartNanoTime) {
                        Response res =
                            sendOverlong.get() ? new ResultMessage(rows) {} : new ReadyMessage();
                        return CompletableFuture.completedFuture(res);
                      }
                    };
                req.setStreamId(source.header.streamId);
                req.setSource(source);
                req.attach(channel.attr(Connection.attributeKey).get());
                return req;
              }
            };
          }
        };
    int queueCapacity = TransportDescriptor.getNativeTransportReceiveQueueCapacityInBytes();
    CqlTestChannel channel = new CqlTestChannel(configurator);
    try {
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
      assertThat(channel.startup(version).type).isEqualTo(Message.Type.READY);
      BufferPool bufferPool = BufferPools.forNetworking();
      long usedBefore = bufferPool.usedSizeInBytes();

      if (version.isGreaterOrEqualTo(ProtocolVersion.V5)) {
        channel.send(options(13, 100, version));
      } else {
        ResultMessage res = new ResultMessage(rows) {};
        res.setStreamId(13);
        channel.writeOutbound(res);
      }

      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      assertThat(responses.get(0).getStreamId()).isEqualTo(13);
      assertThat(((ErrorMessage) responses.get(0)).error)
          .isInstanceOf(ServerError.class)
          .hasMessageContaining("Failed to encode the response");
      assertThat(ClientResourceLimits.getCurrentGlobalUsage()).isEqualTo(0);
      assertThat(bufferPool.usedSizeInBytes()).isEqualTo(usedBefore);

      // connection remains usable after an unencodable response
      sendOverlong.set(false);
      if (version.isGreaterOrEqualTo(ProtocolVersion.V5)) {
        channel.send(options(14, 10, version));
        List<Message.Response> next = channel.responses();
        assertThat(next).hasSize(1);
        assertThat(next.get(0).type).isEqualTo(Message.Type.READY);
      } else {
        channel.sendUnframed(options(14, 0, version));
        List<Message.Response> next = channel.responses();
        assertThat(next).hasSize(1);
        assertThat(next.get(0).type).isEqualTo(Message.Type.SUPPORTED);
      }
    } finally {
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(queueCapacity);
      channel.close();
    }
  }

  @Test
  public void testMultibyteWarningOverMaxStringLengthIsTruncated() {
    String emoji = "\uD83D\uDE00"; // 2 UTF-16 chars, 4 UTF-8 bytes
    String longWarning = emoji.repeat(20_000); // 40,000 chars <= 65535, 80,000 UTF-8 bytes > 65535
    String expected =
        emoji.repeat((FBUtilities.MAX_UNSIGNED_SHORT - " [truncated]".length()) / 4)
            + " [truncated]";

    Result voidResult = new Result.Void().setWarnings(Collections.singletonList(longWarning));
    ResultMessage resultMsg = new ResultMessage(voidResult) {};
    resultMsg.setStreamId(5);
    Envelope encodedResult = resultMsg.encode(ProtocolVersion.V5);
    try {
      Message.Response decoded = Message.responseDecoder().decode(null, encodedResult);
      assertThat(decoded).isInstanceOf(ResultMessage.class);
      assertThat(decoded.getWarnings()).containsExactly(expected);
      assertThat(CBUtil.encodedUTF8Length(decoded.getWarnings().get(0)))
          .isLessThanOrEqualTo(FBUtilities.MAX_UNSIGNED_SHORT);
    } finally {
      encodedResult.release();
    }

    ServerError serverError = new ServerError("boom");
    serverError.setWarnings(Collections.singletonList(longWarning));
    ErrorMessage errorMsg = ErrorMessage.fromException(serverError);
    errorMsg.setStreamId(6);
    Envelope encodedError = errorMsg.encode(ProtocolVersion.V5);
    try {
      Message.Response decoded = Message.responseDecoder().decode(null, encodedError);
      assertThat(decoded).isInstanceOf(ErrorMessage.class);
      assertThat(decoded.getWarnings()).containsExactly(expected);
    } finally {
      encodedError.release();
    }
  }

  @Test
  public void testUnencodableCustomPayloadReleasesBody() {
    Assumptions.assumeTrue(CBUtil.allocator instanceof PooledByteBufAllocator);
    PooledByteBufAllocatorMetric metric = ((PooledByteBufAllocator) CBUtil.allocator).metric();
    ResultMessage response = new ResultMessage(new Result.Void()) {};
    response.setStreamId(15);
    response.setCustomPayload(
        Collections.singletonMap(
            "a".repeat(FBUtilities.MAX_UNSIGNED_SHORT + 1),
            ByteBuffer.allocate(metric.chunkSize())));
    long before = activeHugeAllocations(metric);

    assertThatThrownBy(() -> response.encode(ProtocolVersion.V5))
        .hasRootCauseInstanceOf(IllegalArgumentException.class);
    assertThat(activeHugeAllocations(metric)).isEqualTo(before);
  }

  private static long activeHugeAllocations(PooledByteBufAllocatorMetric metric) {
    long total = 0;
    for (PoolArenaMetric arena : metric.directArenas()) total += arena.numActiveHugeAllocations();
    for (PoolArenaMetric arena : metric.heapArenas()) total += arena.numActiveHugeAllocations();
    return total;
  }

  @Test
  public void testUnencodableV4ResponseIsAnsweredWithServerError() throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    assertThat(channel.startup(ProtocolVersion.V4).type).isEqualTo(Message.Type.READY);

    ReadyMessage unencodable = new ReadyMessage();
    unencodable.setStreamId(13);
    unencodable.setCustomPayload(
        Collections.singletonMap(
            "k".repeat(FBUtilities.MAX_UNSIGNED_SHORT + 1), ByteBuffer.wrap(new byte[] {1})));
    channel.writeOutbound(unencodable);

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(13);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .isInstanceOf(ServerError.class)
        .hasMessageContaining("Failed to encode the response");
    channel.close();
  }

  @Test
  public void testUnencodableV5EventIsDropped() throws Exception {
    CqlTestChannel channel = startedChannel(new HoldingConfigurator());
    EventMessage unencodable =
        new EventMessage(
            new Event.SchemaChange(
                Event.SchemaChange.Change.CREATED,
                Event.SchemaChange.Target.FUNCTION,
                "ks",
                "fn",
                Collections.singletonList("a".repeat(FBUtilities.MAX_UNSIGNED_SHORT + 1)),
                null));
    channel.attr(Dispatcher.EVENT_DISPATCHER).get().accept(unencodable);

    assertThat(channel.responses()).isEmpty();
    channel.close();
  }

  @Test
  public void testUnencodableV5ResponseIsAnsweredWithServerErrorAndReleasesCapacity()
      throws Exception {
    PipelineConfigurator configurator =
        new PipelineConfigurator(
            false,
            false,
            false,
            EncryptionOptions.TlsEncryptionPolicy.UNENCRYPTED,
            () -> v -> true) {
          @Override
          protected Message.Decoder<Message.Request> messageDecoder() {
            return new Message.Decoder<Message.Request>() {
              @Override
              Message.Request decode(Channel channel, Envelope source) {
                Message.Request req =
                    new Message.Request(Message.Type.OPTIONS) {
                      @Override
                      protected CompletableFuture<? extends Response> execute(
                          long queryStartNanoTime) {
                        ReadyMessage res = new ReadyMessage();
                        // a null custom payload key fails response encoding
                        res.setCustomPayload(
                            Collections.singletonMap(null, ByteBuffer.wrap(new byte[] {1})));
                        return CompletableFuture.completedFuture(res);
                      }
                    };
                req.setStreamId(source.header.streamId);
                req.setSource(source);
                req.attach(channel.attr(Connection.attributeKey).get());
                return req;
              }
            };
          }
        };
    int queueCapacity = TransportDescriptor.getNativeTransportReceiveQueueCapacityInBytes();
    CqlTestChannel channel = null;
    try {
      // force V5 requests onto the shared in-flight limits so capacity release is checked
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
      channel = startedChannel(configurator);
      BufferPool bufferPool = BufferPools.forNetworking();
      long usedBefore = bufferPool.usedSizeInBytes();

      channel.send(options(11, 100));

      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      assertThat(responses.get(0).getStreamId()).isEqualTo(11);
      assertThat(((ErrorMessage) responses.get(0)).error)
          .isInstanceOf(ServerError.class)
          .hasMessageContaining("Failed to encode the response");
      assertThat(ClientResourceLimits.getCurrentGlobalUsage()).isEqualTo(0);
      assertThat(bufferPool.usedSizeInBytes()).isEqualTo(usedBefore);
    } finally {
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(queueCapacity);
      if (channel != null) channel.close();
    }
  }

  @Test
  public void testUnexpectedStartupOnReadyConnectionIsAnsweredAndReleasesCapacity()
      throws Exception {
    testUnexpectedStartupOnReadyConnection(ProtocolVersion.V4);
    testUnexpectedStartupOnReadyConnection(ProtocolVersion.V5);
  }

  private void testUnexpectedStartupOnReadyConnection(ProtocolVersion version) throws Exception {
    int queueCapacity = TransportDescriptor.getNativeTransportReceiveQueueCapacityInBytes();
    CqlTestChannel channel = new CqlTestChannel();
    try {
      // force V5 requests onto the shared in-flight limits so capacity release is checked
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
      assertThat(channel.startup(version).type).isEqualTo(Message.Type.READY);
      BufferPool bufferPool = BufferPools.forNetworking();
      long usedBefore = bufferPool.usedSizeInBytes();

      StartupMessage duplicate = new StartupMessage(CqlTestChannel.startupOptions());
      duplicate.setStreamId(9);
      Envelope encoded = duplicate.encode(version);
      if (version.isGreaterOrEqualTo(ProtocolVersion.V5)) channel.send(encoded);
      else channel.sendUnframed(encoded);

      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      assertThat(responses.get(0).getStreamId()).isEqualTo(9);
      assertThat(((ErrorMessage) responses.get(0)).error)
          .isInstanceOf(ProtocolException.class)
          .hasMessageContaining("already initialized");
      assertThat(ClientResourceLimits.getCurrentGlobalUsage()).isEqualTo(0);
      assertThat(bufferPool.usedSizeInBytes()).isEqualTo(usedBefore);
    } finally {
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(queueCapacity);
      channel.close();
    }
  }

  @Test
  public void testUnknownOpcodeClosesConnection() throws Exception {
    // a V4 header with opcode 99
    testInvalidHeaderClosesConnection(4, 0, 0, 1, 99, 0, 0, 0, 0);
  }

  @Test
  public void testResponseOpcodeInRequestClosesConnection() throws Exception {
    // a V4 header with the opcode of RESULT
    testInvalidHeaderClosesConnection(4, 0, 0, 1, Message.Type.RESULT.opcode, 0, 0, 0, 0);
  }

  @Test
  public void testOversizedSingleFrameV5RequestIsRefused() throws Exception {
    for (boolean throwOnOverload : new boolean[] {false, true}) {
      long endpointLimit = ClientResourceLimits.getEndpointLimit();
      int queueCapacity = TransportDescriptor.getNativeTransportReceiveQueueCapacityInBytes();
      HoldingConfigurator configurator = new HoldingConfigurator();
      CqlTestChannel channel = new CqlTestChannel(configurator);
      try {
        TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
        Map<String, String> options = CqlTestChannel.startupOptions();
        if (throwOnOverload) options.put(StartupMessage.THROW_ON_OVERLOAD, "1");
        assertThat(channel.startup(ProtocolVersion.V5, options).type).isEqualTo(Message.Type.READY);
        ClientResourceLimits.setEndpointLimit(50);

        channel.send(options(1, 100));
        List<Message.Response> responses = channel.responses();
        assertThat(responses).hasSize(1);
        assertThat(responses.get(0).getStreamId()).isEqualTo(1);
        assertThat(((ErrorMessage) responses.get(0)).error)
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("exceeds allowed maximum");
        assertThat(configurator.held).isEmpty();
        assertThat(ClientResourceLimits.getCurrentGlobalUsage()).isEqualTo(0);

        // connection remains usable for requests within the limit
        channel.send(options(2, 10));
        assertThat(configurator.held).hasSize(1);
        configurator.releaseAll();
      } finally {
        ClientResourceLimits.setEndpointLimit(endpointLimit);
        TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(queueCapacity);
        configurator.releaseAll();
        channel.close();
      }
    }
  }

  @Test
  public void testFirstFrameHoldingMoreThanEnvelopeClosesConnection() throws Exception {
    // first frame of a non-self-contained envelope holds more bytes than its declared body
    CqlTestChannel channel = startedChannel(new HoldingConfigurator());
    ByteBuffer envelope = bytes(options(1, 100));
    ByteBuffer padded = ByteBuffer.allocate(envelope.remaining() + 1);
    padded.put(envelope).put((byte) 0).flip();
    channel.sendFrame(false, padded);
    assertFatalError(channel, "Invalid value for envelope header body length field");
  }

  @Test
  public void testCloseDuringMultiFrameRequestReleasesCapacity() throws Exception {
    int queueCapacity = TransportDescriptor.getNativeTransportReceiveQueueCapacityInBytes();
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = new CqlTestChannel(configurator);
    try {
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
      assertThat(channel.startup(ProtocolVersion.V5).type).isEqualTo(Message.Type.READY);
      channel.send(options(1, HELD_REQUEST_SIZE));
      assertThat(ClientResourceLimits.getCurrentGlobalUsage()).isEqualTo(HELD_REQUEST_SIZE);

      ByteBuffer bytes = bytes(options(2, MAX_FRAMED_PAYLOAD_SIZE + 100));
      ByteBuffer first = bytes.duplicate();
      first.limit(MAX_FRAMED_PAYLOAD_SIZE);
      channel.sendFrame(false, first);
      assertThat(ClientResourceLimits.getCurrentGlobalUsage())
          .isEqualTo(HELD_REQUEST_SIZE + MAX_FRAMED_PAYLOAD_SIZE + 100);

      channel.close();
      assertThat(ClientResourceLimits.getCurrentGlobalUsage()).isEqualTo(HELD_REQUEST_SIZE);
      configurator.releaseAll();
      assertThat(ClientResourceLimits.getCurrentGlobalUsage()).isEqualTo(0);
    } finally {
      TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(queueCapacity);
      configurator.releaseAll();
      channel.close();
    }
  }

  @Test
  public void testUnsupportedVersionClosesConnection() throws Exception {
    // version 7 is not supported
    testInvalidHeaderClosesConnection(7, 0, 0, 1, Message.Type.OPTIONS.opcode, 0, 0, 0, 0);
  }

  private void testInvalidHeaderClosesConnection(int... header) throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    channel.startup(ProtocolVersion.V4);
    byte[] bytes = new byte[header.length + 100];
    for (int i = 0; i < header.length; i++) bytes[i] = (byte) header[i];
    // the bytes after the header are not processed
    Envelope options = options(2, 0, ProtocolVersion.V4);
    ByteBuffer optionsBytes = bytes(options);
    optionsBytes.get(bytes, header.length, optionsBytes.remaining());
    channel.writeInbound(Unpooled.wrappedBuffer(bytes));
    channel.runPendingTasks();

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(((ErrorMessage) responses.get(0)).error).isInstanceOf(ProtocolException.class);
    assertThat(channel.isOpen()).isFalse();
  }

  private void testInvalidEnvelope(Consumer<ByteBuffer> mutator, int bodySize, String error)
      throws Exception {
    CqlTestChannel channel = startedChannel(new HoldingConfigurator());
    ByteBuffer bytes = bytes(options(1, bodySize));
    mutator.accept(bytes);
    if (bytes.remaining() <= MAX_FRAMED_PAYLOAD_SIZE) {
      channel.sendFrame(true, bytes);
    } else {
      while (bytes.hasRemaining() && channel.isOpen()) {
        ByteBuffer slice = bytes.duplicate();
        slice.limit(slice.position() + Math.min(MAX_FRAMED_PAYLOAD_SIZE, bytes.remaining()));
        bytes.position(slice.limit());
        channel.sendFrame(false, slice);
      }
    }
    assertFatalError(channel, error);
  }

  private static void assertFatalError(CqlTestChannel channel, String error) {
    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining(error);
    assertThat(channel.isOpen()).isFalse();
    assertThat(ClientResourceLimits.getCurrentGlobalUsage()).isEqualTo(0);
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
