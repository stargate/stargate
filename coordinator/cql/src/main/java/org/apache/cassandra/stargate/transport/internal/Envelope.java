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

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler.Sharable;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.MessageToMessageDecoder;
import io.netty.handler.codec.MessageToMessageEncoder;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.EnumSet;
import java.util.List;
import java.util.function.IntPredicate;
import org.apache.cassandra.stargate.exceptions.InvalidRequestException;
import org.apache.cassandra.stargate.metrics.ClientMetrics;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.messages.ErrorMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

public class Envelope {
  public static final byte PROTOCOL_VERSION_MASK = 0x7f;
  public final Header header;
  public final ByteBuf body;

  /**
   * An on-wire message envelope consists of a header and a body.
   *
   * <p>The header is defined the following way in native protocol version 3 and later:
   *
   * <p>0 8 16 24 32 40 +---------+---------+---------+---------+---------+ | version | flags |
   * stream | opcode | +---------+---------+---------+---------+---------+ | length |
   * +---------+---------+---------+---------+
   */
  public Envelope(Header header, ByteBuf body) {
    this.header = header;
    this.body = body;
  }

  public void retain() {
    this.body.retain();
  }

  public boolean release() {
    return this.body.release();
  }

  @VisibleForTesting
  public Envelope clone() {
    return new Envelope(
        this.header, Unpooled.wrappedBuffer(ByteBufferUtil.clone(this.body.nioBuffer())));
  }

  public static Envelope create(
      Message.Type type,
      int streamId,
      ProtocolVersion version,
      EnumSet<Header.Flag> flags,
      ByteBuf body) {
    Header header = new Header(version, flags, streamId, type, (long) body.readableBytes());
    return new Envelope(header, body);
  }

  public ByteBuf encodeHeader() {
    ByteBuf buf = CBUtil.allocator.buffer(9);
    Message.Type type = this.header.type;
    buf.writeByte(type.direction.addToVersion(this.header.version.asInt()));
    buf.writeByte(Envelope.Header.Flag.serialize(this.header.flags));
    // Continue to support writing pre-v3 headers so that we can give proper error messages to
    // drivers that
    // connect with the v1/v2 protocol. See CASSANDRA-11464.
    if (header.version.isGreaterOrEqualTo(ProtocolVersion.V3)) buf.writeShort(header.streamId);
    else buf.writeByte(header.streamId);

    buf.writeByte(type.opcode);
    buf.writeInt(body.readableBytes());
    return buf;
  }

  // Used by V5 and later
  public void encodeHeaderInto(ByteBuffer buf) {
    buf.put((byte) this.header.type.direction.addToVersion(this.header.version.asInt()));
    buf.put((byte) Envelope.Header.Flag.serialize(this.header.flags));
    if (this.header.version.isGreaterOrEqualTo(ProtocolVersion.V3)) {
      buf.putShort((short) this.header.streamId);
    } else {
      buf.put((byte) this.header.streamId);
    }

    buf.put((byte) this.header.type.opcode);
    buf.putInt(this.body.readableBytes());
  }

  // Used by V5 and later
  public void encodeInto(ByteBuffer buf) {
    this.encodeHeaderInto(buf);
    buf.put(body.nioBuffer());
  }

  public static class Header {
    // 9 bytes in protocol version 3 and later
    public static final int LENGTH = 9;

    public static final int BODY_LENGTH_SIZE = 4;

    public final ProtocolVersion version;
    public final EnumSet<Flag> flags;
    public final int streamId;
    public final Message.Type type;
    public final long bodySizeInBytes;

    private Header(
        ProtocolVersion version,
        EnumSet<Flag> flags,
        int streamId,
        Message.Type type,
        long bodySizeInBytes) {
      this.version = version;
      this.flags = flags;
      this.streamId = streamId;
      this.type = type;
      this.bodySizeInBytes = bodySizeInBytes;
    }

    public enum Flag {
      // The order of that enum matters!!
      COMPRESSED,
      TRACING,
      CUSTOM_PAYLOAD,
      WARNING,
      USE_BETA;

      private static final Flag[] ALL_VALUES = values();

      public static EnumSet<Flag> deserialize(int flags) {
        EnumSet<Flag> set = EnumSet.noneOf(Flag.class);
        for (int n = 0; n < ALL_VALUES.length; n++) {
          if ((flags & (1 << n)) != 0) set.add(ALL_VALUES[n]);
        }
        return set;
      }

      public static int serialize(EnumSet<Flag> flags) {
        int i = 0;
        for (Flag flag : flags) i |= 1 << flag.ordinal();
        return i;
      }
    }
  }

  public Envelope with(ByteBuf newBody) {
    return new Envelope(this.header, newBody);
  }

  public static class Decoder extends ByteToMessageDecoder {
    private final long maxTotalLength;
    private final long maxStartupTotalLength;

    private boolean discardingTooLongMessage;
    private long tooLongTotalLength;
    private long tooLongMaxLength;
    private Message.Type tooLongType;
    private long bytesToDiscard;
    private int tooLongStreamId;
    private boolean discardingAfterInvalidHeader;
    private final IntPredicate protocolFilter;

    public Decoder(IntPredicate protocolFilter) {
      this(protocolFilter, TransportDescriptor.getNativeTransportMaxFrameSize());
    }

    public Decoder(IntPredicate protocolFilter, long maxTotalLength) {
      this(protocolFilter, maxTotalLength, maxTotalLength);
    }

    public Decoder(IntPredicate protocolFilter, long maxTotalLength, long maxStartupTotalLength) {
      this.protocolFilter = protocolFilter;
      this.maxTotalLength = maxTotalLength;
      this.maxStartupTotalLength = maxStartupTotalLength;
    }

    /**
     * Used by protocol V5 and later to extract a CQL message header from the buffer containing it,
     * without modifying the position of the underlying buffer. This essentially mirrors the pre-V5
     * code in {@link Decoder#decode(ByteBuf)}, with three differences:
     *
     * <ul>
     *   <li>The input is a ByteBuffer rather than a ByteBuf
     *   <li>This cannot return null, as V5 always deals with entire CQL messages. Coalescing of
     *       bytes off the wire happens at the layer below, in {@link
     *       org.apache.cassandra.stargate.transport.internal.net.FrameDecoder}
     *   <li>This method never throws {@link ProtocolException}. Instead, a subclass of {@link
     *       HeaderExtractionResult} is returned which may provide either a {@link Header} or a
     *       {@link ProtocolException},depending on the result of its {@link
     *       HeaderExtractionResult#isSuccess()} method.
     * </ul>
     *
     * @param buffer ByteBuffer containing the message envelope
     * @return The result of attempting to extract a header from the input buffer.
     */
    HeaderExtractionResult extractHeader(ByteBuffer buffer) {
      // with no body length to skip, the caller treats this as a fatal error
      if (buffer.remaining() < Header.LENGTH)
        return new HeaderExtractionResult.Error(
            new ProtocolException(
                String.format(
                    "Incomplete envelope header: %d of %d bytes",
                    buffer.remaining(), Header.LENGTH)),
            0,
            -1);

      int idx = buffer.position();
      int firstByte = buffer.get(idx++);
      int versionNum = firstByte & PROTOCOL_VERSION_MASK;
      int flags = buffer.get(idx++);
      int streamId = buffer.getShort(idx);
      idx += 2;
      int opcode = buffer.get(idx++) & 0xFF;
      long bodyLength = buffer.getInt(idx);

      // if a negative length is read, return error but report length as 0 so we don't attempt to
      // skip
      if (bodyLength < 0)
        return new HeaderExtractionResult.Error(
            new ProtocolException(
                "Invalid value for envelope header body length field: " + bodyLength),
            streamId,
            bodyLength);

      Message.Direction direction = Message.Direction.extractFromVersion(firstByte);
      Message.Type type;
      ProtocolVersion version;
      EnumSet<Header.Flag> decodedFlags;
      try {
        // This throws a protocol exception if the version number is unsupported,
        // the opcode is unknown or invalid flags are set for the version
        version =
            ProtocolVersion.decode(
                versionNum,
                TransportDescriptor.getNativeTransportAllowOlderProtocols(),
                protocolFilter);
        decodedFlags = decodeFlags(version, flags);
        type = Message.Type.fromOpcode(opcode, direction);
        long totalLength = Header.LENGTH + bodyLength;
        if (type == Message.Type.STARTUP && totalLength > maxStartupTotalLength) {
          return new HeaderExtractionResult.Error(
              new ProtocolException(
                  String.format(
                      "Request is too big: length %d exceeds maximum allowed length %d.",
                      totalLength, maxStartupTotalLength)),
              streamId,
              bodyLength);
        }
        return new HeaderExtractionResult.Success(
            new Header(version, decodedFlags, streamId, type, bodyLength));
      } catch (ProtocolException e) {
        // Including the streamId and bodyLength is a best effort to allow the caller
        // to send a meaningful response to the client and continue processing the
        // rest of the frame. It's possible that these are bogus and may have contributed
        // to the ProtocolException. If so, the upstream CQLMessageHandler should run into
        // further errors and once it breaches its threshold for consecutive errors, it will
        // cause the channel to be closed.
        return new HeaderExtractionResult.Error(e, streamId, bodyLength);
      }
    }

    public List<String> supportedProtcolVersions() {
      return ProtocolVersion.supportedVersions(protocolFilter);
    }

    public abstract static class HeaderExtractionResult {
      enum Outcome {
        SUCCESS,
        ERROR
      };

      private final Outcome outcome;
      private final int streamId;
      private final long bodyLength;

      private HeaderExtractionResult(Outcome outcome, int streamId, long bodyLength) {
        this.outcome = outcome;
        this.streamId = streamId;
        this.bodyLength = bodyLength;
      }

      boolean isSuccess() {
        return outcome == Outcome.SUCCESS;
      }

      int streamId() {
        return streamId;
      }

      long bodyLength() {
        return bodyLength;
      }

      Header header() {
        throw new IllegalStateException(
            String.format("Unable to provide header from extraction result : %s", outcome));
      }

      ProtocolException error() {
        throw new IllegalStateException(
            String.format("Unable to provide error from extraction result : %s", outcome));
      }

      private static class Success extends HeaderExtractionResult {
        private final Header header;

        Success(Header header) {
          super(Outcome.SUCCESS, header.streamId, header.bodySizeInBytes);
          this.header = header;
        }

        @Override
        Header header() {
          return header;
        }
      }

      private static class Error extends HeaderExtractionResult {
        private final ProtocolException error;

        private Error(ProtocolException error, int streamId, long bodyLength) {
          super(Outcome.ERROR, streamId, bodyLength);
          this.error = error;
        }

        @Override
        ProtocolException error() {
          return error;
        }
      }
    }

    @VisibleForTesting
    Envelope decode(ByteBuf buffer) {
      if (discardingTooLongMessage) {
        bytesToDiscard = discard(buffer, bytesToDiscard);
        // If we have discarded everything, throw the exception
        if (bytesToDiscard <= 0) fail();
        return null;
      }

      if (discardingAfterInvalidHeader) {
        buffer.skipBytes(buffer.readableBytes());
        return null;
      }

      int readableBytes = buffer.readableBytes();
      if (readableBytes == 0) return null;

      int idx = buffer.readerIndex();

      // Check the first byte for the protocol version before we wait for a complete header.
      // Protocol versions
      // 1 and 2 use a shorter header, so we may never have a complete header's worth of bytes.
      int firstByte = buffer.getByte(idx++);
      Message.Direction direction = Message.Direction.extractFromVersion(firstByte);
      int versionNum = firstByte & PROTOCOL_VERSION_MASK;
      ProtocolVersion version = null;
      ProtocolException versionError = null;
      try {
        version =
            ProtocolVersion.decode(
                versionNum,
                TransportDescriptor.getNativeTransportAllowOlderProtocols(),
                protocolFilter);
      } catch (ProtocolException e) {
        // defer throw to attempt to extract the stream id
        versionError = e;
      }

      // Wait until we have the complete header. A refused version uses that version's header
      // layout, which is one byte shorter for v1 and v2.
      boolean shortHeader =
          versionError != null
              && versionNum >= ProtocolVersion.V1.asInt()
              && versionNum < ProtocolVersion.V3.asInt();
      if (readableBytes < (shortHeader ? Header.LENGTH - 1 : Header.LENGTH)) {
        // without a complete header there is no stream id to answer on
        if (versionError != null) throw invalidHeader(buffer, versionError);
        return null;
      }

      int flags = buffer.getByte(idx++);
      if (versionError != null) {
        // protocol versions 1 and 2 use a shorter header with a single-byte stream id
        int recoveredStreamId = shortHeader ? buffer.getByte(idx) : buffer.getShort(idx);
        throw ErrorMessage.wrap(invalidHeader(buffer, versionError), recoveredStreamId);
      }
      int streamId = buffer.getShort(idx);

      EnumSet<Header.Flag> decodedFlags;
      try {
        decodedFlags = decodeFlags(version, flags);
      } catch (ProtocolException e) {
        throw ErrorMessage.wrap(invalidHeader(buffer, e), streamId);
      }

      idx += 2;

      // This throws a protocol exceptions if the opcode is unknown
      Message.Type type;
      try {
        type = Message.Type.fromOpcode(buffer.getUnsignedByte(idx++), direction);
      } catch (ProtocolException e) {
        throw ErrorMessage.wrap(invalidHeader(buffer, e), streamId);
      }

      long bodyLength = buffer.getUnsignedInt(idx);
      idx += Header.BODY_LENGTH_SIZE;

      long maxLength = type == Message.Type.STARTUP ? maxStartupTotalLength : maxTotalLength;
      long totalLength = bodyLength + Header.LENGTH;
      if (totalLength > maxLength) {
        // Enter the discard mode and discard everything received so far.
        discardingTooLongMessage = true;
        tooLongStreamId = streamId;
        tooLongTotalLength = totalLength;
        tooLongMaxLength = maxLength;
        tooLongType = type;
        bytesToDiscard = discard(buffer, totalLength);
        if (bytesToDiscard <= 0) fail();
        return null;
      }

      if (buffer.readableBytes() < totalLength) return null;

      ClientMetrics.instance.incrementTotalBytesRead(totalLength);
      ClientMetrics.instance.recordBytesReceivedPerMessage(totalLength);

      // extract body
      ByteBuf body = buffer.slice(idx, (int) bodyLength);
      body.retain();

      idx += bodyLength;
      buffer.readerIndex(idx);

      return new Envelope(new Header(version, decodedFlags, streamId, type, bodyLength), body);
    }

    // Nothing after a header that can't be decoded is processed: the input is dropped and the error
    // is fatal, so the connection is closed once the error has been sent. A silent error stays
    // silent.
    private ProtocolException invalidHeader(ByteBuf buffer, ProtocolException e) {
      discardingAfterInvalidHeader = true;
      buffer.skipBytes(buffer.readableBytes());
      if (!e.isSilent()) return ProtocolException.toFatalException(e);

      return new ProtocolException(e.getMessage(), e.getForcedProtocolVersion()) {
        @Override
        public boolean isFatal() {
          return true;
        }

        @Override
        public boolean isSilent() {
          return true;
        }
      };
    }

    private EnumSet<Header.Flag> decodeFlags(ProtocolVersion version, int flags) {
      EnumSet<Header.Flag> decodedFlags = Header.Flag.deserialize(flags);

      if (version.isBeta() && !decodedFlags.contains(Header.Flag.USE_BETA))
        throw new ProtocolException(
            String.format(
                "Beta version of the protocol used (%s), but USE_BETA flag is unset", version),
            version);
      return decodedFlags;
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf buffer, List<Object> results) {
      Envelope envelope = decode(buffer);
      if (envelope == null) return;

      results.add(envelope);
    }

    private void fail() {
      // Reset to the initial state and throw the exception
      long tooLongTotalLength = this.tooLongTotalLength;
      long tooLongMaxLength = this.tooLongMaxLength;
      boolean tooLongStartup = this.tooLongType == Message.Type.STARTUP;
      this.tooLongTotalLength = 0;
      this.tooLongMaxLength = 0;
      this.tooLongType = null;
      discardingTooLongMessage = false;
      String msg =
          String.format(
              "Request is too big: length %d exceeds maximum allowed length %d.",
              tooLongTotalLength, tooLongMaxLength);
      RuntimeException error =
          tooLongStartup ? new ProtocolException(msg) : new InvalidRequestException(msg);
      throw ErrorMessage.wrap(error, tooLongStreamId);
    }
  }

  // How much remains to be discarded
  private static long discard(ByteBuf buffer, long remainingToDiscard) {
    int availableToDiscard = (int) Math.min(remainingToDiscard, buffer.readableBytes());
    buffer.skipBytes(availableToDiscard);
    return remainingToDiscard - availableToDiscard;
  }

  @Sharable
  public static class Encoder extends MessageToMessageEncoder<Envelope> {
    public static final Encoder instance = new Envelope.Encoder();

    private Encoder() {}

    public void encode(ChannelHandlerContext ctx, Envelope source, List<Object> results) {
      ByteBuf serializedHeader = source.encodeHeader();
      int messageSize = serializedHeader.readableBytes() + source.body.readableBytes();
      ClientMetrics.instance.incrementTotalBytesWritten(messageSize);
      ClientMetrics.instance.recordBytesTransmittedPerMessage(messageSize);

      results.add(serializedHeader);
      results.add(source.body);
    }
  }

  @Sharable
  public static class Decompressor extends MessageToMessageDecoder<Envelope> {
    public static Decompressor instance = new Envelope.Decompressor();

    private Decompressor() {}

    public void decode(ChannelHandlerContext ctx, Envelope source, List<Object> results)
        throws IOException {
      Connection connection = ctx.channel().attr(Connection.attributeKey).get();

      if (!source.header.flags.contains(Header.Flag.COMPRESSED) || connection == null) {
        results.add(source);
        return;
      }

      org.apache.cassandra.stargate.transport.internal.Compressor compressor =
          connection.getCompressor();
      if (compressor == null) {
        results.add(source);
        return;
      }

      try {
        results.add(compressor.decompress(source));
      } catch (Throwable ex) {
        throw ErrorMessage.wrap(ex, source.header.streamId);
      }
    }
  }

  @Sharable
  public static class Compressor extends MessageToMessageEncoder<Envelope> {
    public static Compressor instance = new Compressor();

    private Compressor() {}

    public void encode(ChannelHandlerContext ctx, Envelope source, List<Object> results)
        throws IOException {
      Connection connection = ctx.channel().attr(Connection.attributeKey).get();

      // Never compress STARTUP messages
      if (source.header.type == Message.Type.STARTUP || connection == null) {
        results.add(source);
        return;
      }

      org.apache.cassandra.stargate.transport.internal.Compressor compressor =
          connection.getCompressor();
      if (compressor == null) {
        results.add(source);
        return;
      }
      source.header.flags.add(Header.Flag.COMPRESSED);
      results.add(compressor.compress(source));
    }
  }
}
