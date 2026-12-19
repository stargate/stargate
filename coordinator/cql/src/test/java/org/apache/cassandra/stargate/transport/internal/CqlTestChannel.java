/*
 * Copyright The Stargate Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */
package org.apache.cassandra.stargate.transport.internal;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.stargate.db.AuthenticatedUser;
import io.stargate.db.Authenticator;
import io.stargate.db.Persistence;
import io.stargate.db.metrics.api.ClientInfoMetricsTagProvider;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.net.FrameEncoderCrc;
import org.apache.cassandra.net.FrameEncoderLZ4;
import org.apache.cassandra.stargate.config.EncryptionOptions;
import org.apache.cassandra.stargate.metrics.ClientMetrics;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.messages.ReadyMessage;
import org.apache.cassandra.stargate.transport.internal.messages.StartupMessage;
import org.apache.cassandra.stargate.transport.internal.net.FrameDecoder;
import org.apache.cassandra.stargate.transport.internal.net.FrameDecoderLZ4;
import org.apache.cassandra.stargate.transport.internal.net.GlobalBufferPoolAllocator;

/**
 * An embedded channel with the CQL server pipeline, set up as {@link CqlServer} sets it up for a
 * client connection from {@link #PEER}. Requests reach the {@link Dispatcher}, or are held by a
 * {@link HoldingConfigurator} until the test releases them.
 */
class CqlTestChannel extends EmbeddedChannel {
  static final InetAddress PEER = InetAddress.getLoopbackAddress();
  static final int MAX_FRAMED_PAYLOAD_SIZE = FrameEncoder.Payload.MAX_SIZE - 1;

  private final InetSocketAddress remoteAddress;
  private final Persistence persistence;
  private boolean framed;
  private boolean lz4;

  CqlTestChannel() throws Exception {
    this(PEER, new PipelineConfigurator(false, false, false, UNENCRYPTED, () -> v -> true));
  }

  CqlTestChannel(PipelineConfigurator configurator) throws Exception {
    this(PEER, configurator);
  }

  CqlTestChannel(InetAddress peer, PipelineConfigurator configurator) throws Exception {
    super(false, false);
    configure();
    this.remoteAddress = new InetSocketAddress(peer, 9042);
    this.persistence = persistence();
    register();
    configurator.configureInitialPipeline(
        this,
        (channel, proxy, version) ->
            new ServerConnection(
                channel, 9042, proxy, version, (c, connection) -> {}, persistence, null),
        v -> true);
  }

  private static final EncryptionOptions.TlsEncryptionPolicy UNENCRYPTED =
      EncryptionOptions.TlsEncryptionPolicy.UNENCRYPTED;

  static final SimpleMeterRegistry METER_REGISTRY = new SimpleMeterRegistry();
  private static boolean configured;

  /** Applies the default CQL transport settings and initializes the client metrics, once. */
  static synchronized void configure() {
    if (!configured) {
      TransportDescriptor.applySimpleConfig();
      configured = true;
    }
    ClientMetrics.instance.init(
        Collections.emptyList(), METER_REGISTRY, ClientInfoMetricsTagProvider.DEFAULT, 0);
  }

  static Persistence persistence() {
    Persistence persistence = mock(Persistence.class);
    Persistence.Connection connection = mock(Persistence.Connection.class);
    when(connection.persistence()).thenReturn(persistence);
    when(persistence.newConnection(any())).thenReturn(connection);
    Map<String, List<String>> options = new HashMap<>();
    options.put(StartupMessage.CQL_VERSION, Collections.singletonList("3.4.5"));
    when(persistence.cqlSupportedOptions()).thenReturn(options);
    Authenticator authenticator = mock(Authenticator.class);
    when(persistence.getAuthenticator()).thenReturn(authenticator);
    return persistence;
  }

  static Persistence authPersistence() {
    Persistence persistence = persistence();
    Authenticator authenticator = persistence.getAuthenticator();
    when(authenticator.requireAuthentication()).thenReturn(true);
    when(authenticator.getInternalClassName()).thenReturn("TestAuthenticator");
    Authenticator.SaslNegotiator negotiator = mock(Authenticator.SaslNegotiator.class);
    when(negotiator.evaluateResponse(any())).thenReturn(new byte[0]);
    when(negotiator.isComplete()).thenReturn(true);
    AuthenticatedUser user = mock(AuthenticatedUser.class);
    when(negotiator.getAuthenticatedUser()).thenReturn(user);
    when(authenticator.newSaslNegotiator(any(), any())).thenReturn(negotiator);
    doAnswer(
            inv -> {
              ((Runnable) inv.getArgument(0)).run();
              return null;
            })
        .when(persistence)
        .executeAuthResponse(any());
    return persistence;
  }

  static PipelineConfigurator newConfigurator() {
    return new PipelineConfigurator(false, false, false, UNENCRYPTED, () -> v -> true);
  }

  static EmbeddedChannel newPipelineChannel(
      InetAddress peer, Persistence persistence, boolean suppressFlush) throws Exception {
    EmbeddedChannel channel =
        new EmbeddedChannel(false, false) {
          @Override
          protected SocketAddress remoteAddress0() {
            return new InetSocketAddress(peer, 9042);
          }
        };
    newConfigurator()
        .configureInitialPipeline(
            channel,
            (ch, proxy, version) ->
                new ServerConnection(
                    ch, 9042, proxy, version, (c, connection) -> {}, persistence, null),
            v -> true);
    if (suppressFlush) {
      channel
          .pipeline()
          .addFirst(
              new ChannelOutboundHandlerAdapter() {
                @Override
                public void flush(ChannelHandlerContext ctx) {}
              });
    }
    channel.register();
    return channel;
  }

  static Map<String, String> startupOptions() {
    Map<String, String> options = new HashMap<>();
    options.put(StartupMessage.CQL_VERSION, "3.4.5");
    return options;
  }

  @Override
  protected SocketAddress remoteAddress0() {
    return remoteAddress;
  }

  /** Sends a STARTUP and returns the response; a V5 READY switches the channel to V5 framing. */
  Message.Response startup(ProtocolVersion version) {
    return startup(version, startupOptions());
  }

  Message.Response startup(ProtocolVersion version, Map<String, String> options) {
    Envelope startup = new StartupMessage(options).encode(version);
    writeInbound(Unpooled.wrappedBuffer(startup.encodeHeader(), startup.body));
    runPendingTasks();
    List<Message.Response> responses = responses();
    if (responses.size() != 1)
      throw new AssertionError("Expected one response to STARTUP, got " + responses);
    Message.Response response = responses.get(0);
    framed = version.isGreaterOrEqualTo(ProtocolVersion.V5) && response.type == Message.Type.READY;
    lz4 = framed && "lz4".equalsIgnoreCase(options.get(StartupMessage.COMPRESSION));
    return response;
  }

  /** Writes the bytes of the envelope, unframed. */
  void sendUnframed(Envelope envelope) {
    writeInbound(Unpooled.wrappedBuffer(envelope.encodeHeader(), envelope.body));
    runPendingTasks();
  }

  /** Writes the payload in one V5 frame. */
  void sendFrame(boolean isSelfContained, ByteBuffer bytes) {
    writeInbound(frame(isSelfContained, bytes, lz4));
    runPendingTasks();
  }

  /** Writes the bytes of the envelope in one self-contained frame, or in several if it is large. */
  void send(Envelope envelope) {
    ByteBuffer bytes = bytes(envelope);
    if (bytes.remaining() <= MAX_FRAMED_PAYLOAD_SIZE) {
      sendFrame(true, bytes);
      return;
    }
    while (bytes.hasRemaining()) {
      ByteBuffer slice = bytes.duplicate();
      slice.limit(slice.position() + Math.min(MAX_FRAMED_PAYLOAD_SIZE, bytes.remaining()));
      bytes.position(slice.limit());
      sendFrame(false, slice);
    }
  }

  static ByteBuf frame(boolean isSelfContained, ByteBuffer bytes) {
    return frame(isSelfContained, bytes, false);
  }

  static ByteBuf frame(boolean isSelfContained, ByteBuffer bytes, boolean lz4) {
    FrameEncoder encoderHandler = lz4 ? FrameEncoderLZ4.fastInstance : FrameEncoderCrc.instance;
    FrameEncoder.Payload payload =
        encoderHandler.allocator().allocate(isSelfContained, bytes.remaining());
    payload.buffer.put(bytes);
    payload.finish();
    EmbeddedChannel encoder = new EmbeddedChannel(encoderHandler);
    encoder.writeOutbound(payload);
    ByteBuf frame = encoder.readOutbound();
    // the channel reads into buffers of the pool's allocator
    ByteBuf copy =
        GlobalBufferPoolAllocator.instance.directBuffer(frame.readableBytes()).writeBytes(frame);
    frame.release();
    return copy;
  }

  static ByteBuffer bytes(Envelope envelope) {
    ByteBuf header = envelope.encodeHeader();
    ByteBuffer bytes = ByteBuffer.allocate(header.readableBytes() + envelope.body.readableBytes());
    bytes.put(header.nioBuffer());
    bytes.put(envelope.body.nioBuffer());
    header.release();
    envelope.release();
    bytes.flip();
    return bytes;
  }

  /** The responses written so far. */
  List<Message.Response> responses() {
    List<Message.Response> responses = new ArrayList<>();
    for (Envelope envelope : envelopes()) {
      Envelope toRelease = envelope;
      try {
        if (!framed && envelope.header.flags.contains(Envelope.Header.Flag.COMPRESSED)) {
          toRelease = null;
          toRelease = Compressor.LZ4Compressor.instance.decompress(envelope);
        }
        responses.add(Message.responseDecoder().decode(this, toRelease));
      } catch (Exception e) {
        throw new RuntimeException(e);
      } finally {
        if (toRelease != null) toRelease.release();
      }
    }
    return responses;
  }

  private List<Envelope> envelopes() {
    runPendingTasks();
    ByteBuf written = Unpooled.buffer();
    ByteBuf envelopeBytes = null;
    try {
      for (Object out = readOutbound(); out != null; out = readOutbound()) {
        ByteBuf buf = (ByteBuf) out;
        written.writeBytes(buf);
        buf.release();
      }

      if (framed && lz4) {
        envelopeBytes = Unpooled.buffer();
        if (written.isReadable()) {
          ByteBuf dest = envelopeBytes;
          FrameDecoderLZ4 frameDecoder = FrameDecoderLZ4.fast(GlobalBufferPoolAllocator.instance);
          EmbeddedChannel decoderChannel = new EmbeddedChannel(frameDecoder);
          frameDecoder.activate(
              f -> {
                FrameDecoder.IntactFrame intact = (FrameDecoder.IntactFrame) f;
                dest.writeBytes(intact.contents.get());
                intact.consume();
                return true;
              });
          ByteBuf pooled =
              GlobalBufferPoolAllocator.instance
                  .directBuffer(written.readableBytes())
                  .writeBytes(written);
          decoderChannel.writeInbound(pooled);
          decoderChannel.close();
        }
      } else if (framed) {
        envelopeBytes = Unpooled.buffer();
        while (written.isReadable()) {
          int header3b =
              (written.getByte(written.readerIndex()) & 0xFF)
                  | (written.getByte(written.readerIndex() + 1) & 0xFF) << 8
                  | (written.getByte(written.readerIndex() + 2) & 0xFF) << 16;
          int payloadLength = header3b & 0x1FFFF;
          written.skipBytes(6);
          envelopeBytes.writeBytes(written, payloadLength);
          written.skipBytes(4);
        }
      } else {
        envelopeBytes = written;
      }

      List<Envelope> envelopes = new ArrayList<>();
      Envelope.Decoder decoder = new Envelope.Decoder(v -> true);
      for (Envelope envelope = decoder.decode(envelopeBytes);
          envelope != null;
          envelope = decoder.decode(envelopeBytes)) envelopes.add(envelope);
      return envelopes;
    } finally {
      if (envelopeBytes != null && envelopeBytes != written) envelopeBytes.release();
      written.release();
    }
  }

  /** A pipeline configurator whose message consumer holds the requests it receives. */
  static class HoldingConfigurator extends PipelineConfigurator {
    final ConcurrentLinkedQueue<Held> held = new ConcurrentLinkedQueue<>();

    HoldingConfigurator() {
      super(false, false, false, UNENCRYPTED, () -> v -> true);
    }

    @Override
    protected CQLMessageHandler.MessageConsumer<Message.Request> messageConsumer() {
      return (channel, request, converter) -> held.add(new Held(channel, request, converter));
    }

    /** Releases the capacity and buffers of the held requests without answering them. */
    void releaseAll() {
      for (Held request = held.poll(); request != null; request = held.poll()) request.release();
    }
  }

  static class Held {
    final Channel channel;
    final Message.Request request;
    final Dispatcher.FlushItemConverter converter;

    Held(Channel channel, Message.Request request, Dispatcher.FlushItemConverter converter) {
      this.channel = channel;
      this.request = request;
      this.converter = converter;
    }

    /** Releases the capacity and buffers of the request, as flushing its response would. */
    void release() {
      converter.toFlushItem(channel, request, new ReadyMessage()).release();
    }
  }
}
