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
import io.netty.channel.*;
import io.stargate.db.ClientInfo;
import io.stargate.db.ImmutableParameters;
import io.stargate.db.Parameters;
import io.stargate.db.Persistence;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.messages.*;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.UUIDGen;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A message from the CQL binary protocol. */
public abstract class Message {
  protected static final Logger logger = LoggerFactory.getLogger(Message.class);
  private static final String WARNING_TRUNCATED_SUFFIX = " [truncated]";

  public interface Codec<M extends Message> extends CBCodec<M> {}

  public enum Direction {
    REQUEST,
    RESPONSE;

    public static Direction extractFromVersion(int versionWithDirection) {
      return (versionWithDirection & 0x80) == 0 ? REQUEST : RESPONSE;
    }

    public int addToVersion(int rawVersion) {
      return this == REQUEST ? (rawVersion & 0x7F) : (rawVersion | 0x80);
    }
  }

  public enum Type {
    ERROR(0, Direction.RESPONSE, ErrorMessage.codec),
    STARTUP(1, Direction.REQUEST, StartupMessage.codec),
    READY(2, Direction.RESPONSE, ReadyMessage.codec),
    AUTHENTICATE(3, Direction.RESPONSE, AuthenticateMessage.codec),
    CREDENTIALS(4, Direction.REQUEST, UnsupportedMessageCodec.instance),
    OPTIONS(5, Direction.REQUEST, OptionsMessage.codec),
    SUPPORTED(6, Direction.RESPONSE, SupportedMessage.codec),
    QUERY(7, Direction.REQUEST, QueryMessage.codec),
    RESULT(8, Direction.RESPONSE, ResultMessage.codec),
    PREPARE(9, Direction.REQUEST, PrepareMessage.codec),
    EXECUTE(10, Direction.REQUEST, ExecuteMessage.codec),
    REGISTER(11, Direction.REQUEST, RegisterMessage.codec),
    EVENT(12, Direction.RESPONSE, EventMessage.codec),
    BATCH(13, Direction.REQUEST, BatchMessage.codec),
    AUTH_CHALLENGE(14, Direction.RESPONSE, AuthChallenge.codec),
    AUTH_RESPONSE(15, Direction.REQUEST, AuthResponse.codec),
    AUTH_SUCCESS(16, Direction.RESPONSE, AuthSuccess.codec);

    public final int opcode;
    public final Direction direction;
    public final Codec<?> codec;

    private static final Type[] opcodeIdx;

    static {
      int maxOpcode = -1;
      for (Type type : Type.values()) maxOpcode = Math.max(maxOpcode, type.opcode);
      opcodeIdx = new Type[maxOpcode + 1];
      for (Type type : Type.values()) {
        if (opcodeIdx[type.opcode] != null) throw new IllegalStateException("Duplicate opcode");
        opcodeIdx[type.opcode] = type;
      }
    }

    Type(int opcode, Direction direction, Codec<?> codec) {
      this.opcode = opcode;
      this.direction = direction;
      this.codec = codec;
    }

    public static Type fromOpcode(int opcode, Direction direction) {
      if (opcode < 0 || opcode >= opcodeIdx.length)
        throw new ProtocolException(String.format("Unknown opcode %d", opcode));
      Type t = opcodeIdx[opcode];
      if (t == null) throw new ProtocolException(String.format("Unknown opcode %d", opcode));
      if (t.direction != direction)
        throw new ProtocolException(
            String.format(
                "Wrong protocol direction (expected %s, got %s) for opcode %d (%s)",
                t.direction, direction, opcode, t));
      return t;
    }

    @VisibleForTesting
    public Codec<?> unsafeSetCodec(Codec<?> codec)
        throws NoSuchFieldException, IllegalAccessException {
      Codec<?> original = this.codec;
      Field field = Type.class.getDeclaredField("codec");
      field.setAccessible(true);
      Field modifiers = Field.class.getDeclaredField("modifiers");
      modifiers.setAccessible(true);
      modifiers.setInt(field, field.getModifiers() & ~Modifier.FINAL);
      field.set(this, codec);
      return original;
    }
  }

  public final Type type;
  protected Connection connection;
  private int streamId;
  private Envelope source;
  protected Map<String, ByteBuffer> customPayload;
  protected ProtocolVersion forcedProtocolVersion = null;

  protected Message(Type type) {
    this.type = type;
  }

  public void attach(Connection connection) {
    this.connection = connection;
  }

  public Connection connection() {
    return connection;
  }

  public Message setStreamId(int streamId) {
    this.streamId = streamId;
    return this;
  }

  public int getStreamId() {
    return streamId;
  }

  public void setSource(Envelope source) {
    this.source = source;
  }

  public Envelope getSource() {
    return source;
  }

  public Map<String, ByteBuffer> getCustomPayload() {
    return customPayload;
  }

  public void setCustomPayload(Map<String, ByteBuffer> customPayload) {
    this.customPayload = customPayload;
  }

  public String debugString() {
    return String.format(
        "(%s:%s:%s)",
        type, streamId, connection == null ? "null" : connection.getVersion().asInt());
  }

  // Cassandra {4.0.10} Added the following method for stargate
  public Persistence.Connection persistenceConnection() {
    assert connection instanceof ServerConnection;
    return ((ServerConnection) connection).persistenceConnection();
  }

  public Persistence persistence() {
    return persistenceConnection().persistence();
  }

  public ClientInfo clientInfo() {
    assert connection instanceof ServerConnection;
    return ((ServerConnection) connection).clientInfo();
  }

  public abstract static class Request extends Message {
    private boolean tracingRequested;

    protected Request(Type type) {
      super(type);

      if (type.direction != Direction.REQUEST) throw new IllegalArgumentException();
    }

    protected boolean isTraceable() {
      return false;
    }
    // Cassandra {4.0.10} changed the execute method arguments
    protected abstract CompletableFuture<? extends Response> execute(long queryStartNanoTime);

    // Copied this method as is should not be used
    public final CompletableFuture<? extends Response> execute(
        QueryState queryState, long queryStartNanoTime) {
      boolean shouldTrace = false;
      UUID tracingSessionId = null;

      if (isTraceable()) {
        if (isTracingRequested()) {
          shouldTrace = true;
          tracingSessionId = UUIDGen.getTimeUUID();
          Tracing.instance.newSession(tracingSessionId, getCustomPayload());
        } else if (StorageService.instance.shouldTraceProbablistically()) {
          shouldTrace = true;
          Tracing.instance.newSession(getCustomPayload());
        }
      }

      final UUID tracingId = tracingSessionId;
      CompletableFuture<? extends Response> response;
      try {
        response = execute(queryStartNanoTime);
      } catch (RuntimeException | Error e) {
        logger.trace("Failed to execute request: {}", this, e);
        throw e;
      } finally {
        if (shouldTrace) Tracing.instance.stopSession();
      }

      if (isTraceable() && isTracingRequested())
        response.thenAccept(resp -> resp.setTracingId(tracingId));

      return response;
    }

    void setTracingRequested() {
      tracingRequested = true;
    }

    boolean isTracingRequested() {
      return tracingRequested;
    }

    protected Parameters makeParameters(QueryOptions options) {
      return ImmutableParameters.builder()
          .consistencyLevel(options.getConsistency())
          .serialConsistencyLevel(Optional.ofNullable(options.getSerialConsistency()))
          .protocolVersion(options.getProtocolVersion())
          .pageSize(
              options.getPageSize() < 0
                  ? OptionalInt.empty()
                  : OptionalInt.of(options.getPageSize()))
          .pagingState(Optional.ofNullable(options.getPagingState()))
          .defaultTimestamp(
              options.getTimestamp() == Long.MIN_VALUE
                  ? OptionalLong.empty()
                  : OptionalLong.of(options.getTimestamp()))
          .nowInSeconds(
              options.getNowInSeconds() == Integer.MIN_VALUE
                  ? OptionalInt.empty()
                  : OptionalInt.of(options.getNowInSeconds()))
          .defaultKeyspace(Optional.ofNullable(options.getKeyspace()))
          .skipMetadataInResult(options.skipMetadata())
          .customPayload(Optional.ofNullable(getCustomPayload()))
          .tracingRequested(isTracingRequested())
          .build();
    }

    protected Parameters makeParameters(String keyspace) {
      return ImmutableParameters.builder()
          .customPayload(Optional.ofNullable(getCustomPayload()))
          .tracingRequested(isTracingRequested())
          .defaultKeyspace(Optional.ofNullable(keyspace))
          .build();
    }
  }

  public abstract static class Response extends Message {
    protected UUID tracingId;
    protected List<String> warnings;

    protected Response(Type type) {
      super(type);

      if (type.direction != Direction.RESPONSE) throw new IllegalArgumentException();
    }

    public Message setTracingId(UUID tracingId) {
      this.tracingId = tracingId;
      return this;
    }

    UUID getTracingId() {
      return tracingId;
    }

    public Message setWarnings(List<String> warnings) {
      this.warnings = warnings;
      return this;
    }

    public List<String> getWarnings() {
      return warnings;
    }
  }

  public Envelope encode(ProtocolVersion version) {
    EnumSet<Envelope.Header.Flag> flags = EnumSet.noneOf(Envelope.Header.Flag.class);
    @SuppressWarnings("unchecked")
    Codec<Message> codec = (Codec<Message>) this.type.codec;
    ByteBuf body = null;
    try {
      int messageSize = codec.encodedSize(this, version);
      if (this instanceof Response) {
        Response message = (Response) this;
        UUID tracingId = message.getTracingId();
        Map<String, ByteBuffer> customPayload = message.getCustomPayload();
        if (tracingId != null) messageSize += CBUtil.sizeOfUUID(tracingId);
        List<String> warnings = message.getWarnings();
        if (warnings != null) {
          if (version.isSmallerThan(ProtocolVersion.V4))
            throw new ProtocolException(
                "Must not send frame with WARNING flag for native protocol version < 4");
          warnings = truncateWarnings(warnings);
          messageSize += CBUtil.sizeOfStringList(warnings);
        }
        if (customPayload != null) {
          if (version.isSmallerThan(ProtocolVersion.V4))
            throw new ProtocolException(
                "Must not send frame with CUSTOM_PAYLOAD flag for native protocol version < 4");
          messageSize += CBUtil.sizeOfBytesMap(customPayload);
        }
        body = CBUtil.allocator.buffer(messageSize);
        if (tracingId != null) {
          CBUtil.writeUUID(tracingId, body);
          flags.add(Envelope.Header.Flag.TRACING);
        }
        if (customPayload != null) {
          CBUtil.writeBytesMap(customPayload, body);
          flags.add(Envelope.Header.Flag.CUSTOM_PAYLOAD);
        }
        if (warnings != null) {
          CBUtil.writeStringList(warnings, body);
          flags.add(Envelope.Header.Flag.WARNING);
        }
      } else {
        assert this instanceof Request;
        if (((Request) this).isTracingRequested()) flags.add(Envelope.Header.Flag.TRACING);
        Map<String, ByteBuffer> payload = getCustomPayload();
        if (payload != null) messageSize += CBUtil.sizeOfBytesMap(payload);
        body = CBUtil.allocator.buffer(messageSize);
        if (payload != null) {
          CBUtil.writeBytesMap(payload, body);
          flags.add(Envelope.Header.Flag.CUSTOM_PAYLOAD);
        }
      }

      codec.encode(this, body, version);

      // if the driver attempted to connect with a protocol version lower than the minimum supported
      // version, respond with a protocol error message with the correct message header for that
      // version
      ProtocolVersion responseVersion =
          forcedProtocolVersion == null ? version : forcedProtocolVersion;

      if (responseVersion.isBeta()) flags.add(Envelope.Header.Flag.USE_BETA);

      return Envelope.create(type, getStreamId(), responseVersion, flags, body);
    } catch (Throwable e) {
      if (body != null) body.release();
      throw ErrorMessage.wrap(e, getStreamId());
    }
  }

  private static List<String> truncateWarnings(List<String> warnings) {
    List<String> truncated = null;
    for (int i = 0; i < warnings.size(); i++) {
      String warning = warnings.get(i);
      if (warning != null && CBUtil.encodedUTF8Length(warning) > FBUtilities.MAX_UNSIGNED_SHORT) {
        if (truncated == null) truncated = new ArrayList<>(warnings);
        truncated.set(
            i,
            CBUtil.truncateString(
                    warning, FBUtilities.MAX_UNSIGNED_SHORT - WARNING_TRUNCATED_SUFFIX.length())
                + WARNING_TRUNCATED_SUFFIX);
      }
    }
    return truncated == null ? warnings : truncated;
  }

  abstract static class Decoder<M extends Message> {
    static Message decodeMessage(Channel channel, Envelope inbound) {
      boolean isRequest = inbound.header.type.direction == Direction.REQUEST;
      boolean isTracing = inbound.header.flags.contains(Envelope.Header.Flag.TRACING);
      boolean isCustomPayload = inbound.header.flags.contains(Envelope.Header.Flag.CUSTOM_PAYLOAD);
      boolean hasWarning = inbound.header.flags.contains(Envelope.Header.Flag.WARNING);

      UUID tracingId = isRequest || !isTracing ? null : CBUtil.readUUID(inbound.body);
      Map<String, ByteBuffer> customPayload =
          !isCustomPayload ? null : CBUtil.readBytesMap(inbound.body);
      List<String> warnings = isRequest || !hasWarning ? null : CBUtil.readStringList(inbound.body);

      if (isCustomPayload && inbound.header.version.isSmallerThan(ProtocolVersion.V4))
        throw new ProtocolException(
            "Received frame with CUSTOM_PAYLOAD flag for native protocol version < 4");

      Message message = inbound.header.type.codec.decode(inbound.body, inbound.header.version);
      message.setStreamId(inbound.header.streamId);
      message.setSource(inbound);
      message.setCustomPayload(customPayload);

      if (isRequest) {
        assert message instanceof Request;
        Request req = (Request) message;
        Connection connection = channel.attr(Connection.attributeKey).get();

        if (connection != null
            && ((ServerConnection) connection).clientInfo() != null
            && ((ServerConnection) connection).clientInfo().getAuthenticatedUser() != null) {
          ClientInfo clientInfo = ((ServerConnection) connection).clientInfo();

          if (customPayload != null) {
            clientInfo.storeAuthenticationData(customPayload);
          } else {
            Map<String, ByteBuffer> payload = new HashMap<>();
            clientInfo.storeAuthenticationData(payload);
            message.setCustomPayload(payload);
          }
        }

        req.attach(connection);
        if (isTracing) req.setTracingRequested();
      } else {
        assert message instanceof Response;
        if (isTracing) ((Response) message).setTracingId(tracingId);
        if (hasWarning) ((Response) message).setWarnings(warnings);
      }
      return message;
    }

    abstract M decode(Channel channel, Envelope inbound);

    private static class RequestDecoder extends Decoder<Request> {
      Request decode(Channel channel, Envelope request) {
        if (request.header.type.direction != Direction.REQUEST)
          throw new ProtocolException(
              String.format(
                  "Unexpected RESPONSE message %s, expecting REQUEST", request.header.type));

        return (Request) decodeMessage(channel, request);
      }
    }

    private static class ResponseDecoder extends Decoder<Response> {
      Response decode(Channel channel, Envelope response) {
        if (response.header.type.direction != Direction.RESPONSE)
          throw new ProtocolException(
              String.format(
                  "Unexpected REQUEST message %s, expecting RESPONSE", response.header.type));

        return (Response) decodeMessage(channel, response);
      }
    }
  }

  private static final Decoder.RequestDecoder REQUEST_DECODER = new Decoder.RequestDecoder();
  private static final Decoder.ResponseDecoder RESPONSE_DECODER = new Decoder.ResponseDecoder();

  static Decoder<Message.Request> requestDecoder() {
    return REQUEST_DECODER;
  }

  static Decoder<Message.Response> responseDecoder() {
    return RESPONSE_DECODER;
  }
}
