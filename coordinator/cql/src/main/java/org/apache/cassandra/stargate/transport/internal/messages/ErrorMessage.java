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
package org.apache.cassandra.stargate.transport.internal.messages;

import com.datastax.oss.driver.shaded.guava.common.annotations.VisibleForTesting;
import com.datastax.oss.driver.shaded.guava.common.base.Predicate;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableMap;
import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.CodecException;
import java.net.InetAddress;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.cassandra.stargate.cql3.functions.FunctionName;
import org.apache.cassandra.stargate.db.ConsistencyLevel;
import org.apache.cassandra.stargate.db.WriteType;
import org.apache.cassandra.stargate.exceptions.AlreadyExistsException;
import org.apache.cassandra.stargate.exceptions.AuthenticationException;
import org.apache.cassandra.stargate.exceptions.CDCWriteException;
import org.apache.cassandra.stargate.exceptions.CasWriteTimeoutException;
import org.apache.cassandra.stargate.exceptions.CasWriteUnknownResultException;
import org.apache.cassandra.stargate.exceptions.ConfigurationException;
import org.apache.cassandra.stargate.exceptions.ExceptionCode;
import org.apache.cassandra.stargate.exceptions.FunctionExecutionException;
import org.apache.cassandra.stargate.exceptions.InvalidRequestException;
import org.apache.cassandra.stargate.exceptions.IsBootstrappingException;
import org.apache.cassandra.stargate.exceptions.OverloadedException;
import org.apache.cassandra.stargate.exceptions.PersistenceException;
import org.apache.cassandra.stargate.exceptions.PreparedQueryNotFoundException;
import org.apache.cassandra.stargate.exceptions.ReadFailureException;
import org.apache.cassandra.stargate.exceptions.ReadTimeoutException;
import org.apache.cassandra.stargate.exceptions.RequestFailureException;
import org.apache.cassandra.stargate.exceptions.RequestFailureReason;
import org.apache.cassandra.stargate.exceptions.RequestTimeoutException;
import org.apache.cassandra.stargate.exceptions.SyntaxException;
import org.apache.cassandra.stargate.exceptions.TruncateException;
import org.apache.cassandra.stargate.exceptions.UnauthorizedException;
import org.apache.cassandra.stargate.exceptions.UnavailableException;
import org.apache.cassandra.stargate.exceptions.WriteFailureException;
import org.apache.cassandra.stargate.exceptions.WriteTimeoutException;
import org.apache.cassandra.stargate.locator.InetAddressAndPort;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.ServerError;
import org.apache.cassandra.stargate.transport.internal.CBUtil;
import org.apache.cassandra.stargate.transport.internal.Message;
import org.apache.cassandra.stargate.utils.MD5Digest;
import org.apache.cassandra.utils.FBUtilities;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Message to indicate an error to the client. */
public class ErrorMessage extends Message.Response {
  private static final Logger logger = LoggerFactory.getLogger(ErrorMessage.class);

  public static final Message.Codec<ErrorMessage> codec =
      new Message.Codec<ErrorMessage>() {
        @Override
        public ErrorMessage decode(ByteBuf body, ProtocolVersion version) {
          ExceptionCode code = ExceptionCode.fromValue(body.readInt());
          String msg = CBUtil.readString(body);

          PersistenceException pe = null;
          switch (code) {
            case SERVER_ERROR:
              pe = new ServerError(msg);
              break;
            case PROTOCOL_ERROR:
              pe = new ProtocolException(msg);
              break;
            case BAD_CREDENTIALS:
              pe = new AuthenticationException(msg);
              break;
            case UNAVAILABLE:
              {
                ConsistencyLevel cl = CBUtil.readConsistencyLevel(body);
                int required = body.readInt();
                int alive = body.readInt();
                pe = UnavailableException.create(cl, required, alive);
              }
              break;
            case OVERLOADED:
              pe = new OverloadedException(msg);
              break;
            case IS_BOOTSTRAPPING:
              pe = new IsBootstrappingException();
              break;
            case TRUNCATE_ERROR:
              pe = new TruncateException(msg);
              break;
            case WRITE_FAILURE:
            case READ_FAILURE:
              {
                ConsistencyLevel cl = CBUtil.readConsistencyLevel(body);
                int received = body.readInt();
                int blockFor = body.readInt();
                // The number of failures is also present in protocol v5, but used instead to
                // specify the size of the failure map
                int failure = body.readInt();

                Map<InetAddressAndPort, RequestFailureReason> failureReasonByEndpoint;
                if (version.isGreaterOrEqualTo(ProtocolVersion.V5)) {
                  ImmutableMap.Builder<InetAddressAndPort, RequestFailureReason> builder =
                      ImmutableMap.builderWithExpectedSize(failure);
                  for (int i = 0; i < failure; i++) {
                    InetAddress endpoint = CBUtil.readInetAddr(body);
                    RequestFailureReason failureReason =
                        RequestFailureReason.fromCode(body.readUnsignedShort());
                    builder.put(InetAddressAndPort.getByAddress(endpoint), failureReason);
                  }
                  failureReasonByEndpoint = builder.build();
                } else {
                  failureReasonByEndpoint = Collections.emptyMap();
                }

                if (code == ExceptionCode.WRITE_FAILURE) {
                  WriteType writeType = Enum.valueOf(WriteType.class, CBUtil.readString(body));
                  pe =
                      new WriteFailureException(
                          cl, received, blockFor, writeType, failureReasonByEndpoint);
                } else {
                  byte dataPresent = body.readByte();
                  pe =
                      new ReadFailureException(
                          cl, received, blockFor, dataPresent != 0, failureReasonByEndpoint);
                }
              }
              break;
            case WRITE_TIMEOUT:
            case READ_TIMEOUT:
              {
                ConsistencyLevel cl = CBUtil.readConsistencyLevel(body);
                int received = body.readInt();
                int blockFor = body.readInt();
                if (code == ExceptionCode.WRITE_TIMEOUT) {
                  WriteType writeType = Enum.valueOf(WriteType.class, CBUtil.readString(body));
                  if (version.isGreaterOrEqualTo(ProtocolVersion.V5)
                      && writeType == WriteType.CAS) {
                    int contentions = body.readShort();
                    pe =
                        new CasWriteTimeoutException(
                            writeType, cl, received, blockFor, contentions);
                  } else {
                    pe = new WriteTimeoutException(writeType, cl, received, blockFor);
                  }
                } else {
                  byte dataPresent = body.readByte();
                  pe = new ReadTimeoutException(cl, received, blockFor, dataPresent != 0);
                }
                break;
              }
            case FUNCTION_FAILURE:
              String fKeyspace = CBUtil.readString(body);
              String fName = CBUtil.readString(body);
              List<String> argTypes = CBUtil.readStringList(body);
              pe =
                  new FunctionExecutionException(new FunctionName(fKeyspace, fName), argTypes, msg);
              break;
            case UNPREPARED:
              {
                MD5Digest id = MD5Digest.wrap(CBUtil.readBytes(body));
                pe = new PreparedQueryNotFoundException(id);
              }
              break;
            case SYNTAX_ERROR:
              pe = new SyntaxException(msg);
              break;
            case UNAUTHORIZED:
              pe = new UnauthorizedException(msg);
              break;
            case INVALID:
              pe = new InvalidRequestException(msg);
              break;
            case CONFIG_ERROR:
              pe = new ConfigurationException(msg);
              break;
            case CDC_WRITE_FAILURE:
              pe = new CDCWriteException(msg);
              break;
            case ALREADY_EXISTS:
              String ksName = CBUtil.readString(body);
              String cfName = CBUtil.readString(body);
              if (cfName.isEmpty()) pe = new AlreadyExistsException(ksName);
              else pe = new AlreadyExistsException(ksName, cfName);
              break;
            case CAS_WRITE_UNKNOWN:
              assert version.isGreaterOrEqualTo(ProtocolVersion.V5);

              ConsistencyLevel cl = CBUtil.readConsistencyLevel(body);
              int received = body.readInt();
              int blockFor = body.readInt();
              pe = new CasWriteUnknownResultException(cl, received, blockFor);
              break;
          }
          return new ErrorMessage(pe);
        }

        @Override
        public void encode(ErrorMessage msg, ByteBuf dest, ProtocolVersion version) {
          final PersistenceException err = getBackwardsCompatibleException(msg, version);
          dest.writeInt(err.code().value);
          CBUtil.writeString(errorString(err), dest);

          switch (err.code()) {
            case UNAVAILABLE:
              UnavailableException ue = (UnavailableException) err;
              CBUtil.writeConsistencyLevel(ue.consistency, dest);
              dest.writeInt(ue.required);
              dest.writeInt(ue.alive);
              break;
            case WRITE_FAILURE:
            case READ_FAILURE:
              {
                RequestFailureException rfe = (RequestFailureException) err;

                CBUtil.writeConsistencyLevel(rfe.consistency, dest);
                dest.writeInt(rfe.received);
                dest.writeInt(rfe.blockFor);
                // The number of failures is also present in protocol v5, but used instead to
                // specify the size of the failure map
                dest.writeInt(rfe.failureReasonByEndpoint.size());

                if (version.isGreaterOrEqualTo(ProtocolVersion.V5)) {
                  for (Map.Entry<InetAddressAndPort, RequestFailureReason> entry :
                      rfe.failureReasonByEndpoint.entrySet()) {
                    CBUtil.writeInetAddr(entry.getKey().address, dest);
                    dest.writeShort(entry.getValue().code);
                  }
                }

                if (err.code() == ExceptionCode.WRITE_FAILURE)
                  CBUtil.writeAsciiString(((WriteFailureException) rfe).writeType.toString(), dest);
                else dest.writeByte((byte) (((ReadFailureException) rfe).dataPresent ? 1 : 0));
                break;
              }
            case WRITE_TIMEOUT:
            case READ_TIMEOUT:
              RequestTimeoutException rte = (RequestTimeoutException) err;

              CBUtil.writeConsistencyLevel(rte.consistency, dest);
              dest.writeInt(rte.received);
              dest.writeInt(rte.blockFor);
              if (err.code() == ExceptionCode.WRITE_TIMEOUT) {
                CBUtil.writeAsciiString(((WriteTimeoutException) rte).writeType.toString(), dest);
                // CasWriteTimeoutException already implies protocol V5, but double check to be
                // safe.
                if (version.isGreaterOrEqualTo(ProtocolVersion.V5)
                    && rte instanceof CasWriteTimeoutException)
                  dest.writeShort(((CasWriteTimeoutException) rte).contentions);
              } else {
                dest.writeByte((byte) (((ReadTimeoutException) rte).dataPresent ? 1 : 0));
              }
              break;
            case FUNCTION_FAILURE:
              FunctionExecutionException fee = (FunctionExecutionException) msg.error;
              CBUtil.writeAsciiString(fee.functionName.keyspace, dest);
              CBUtil.writeAsciiString(fee.functionName.name, dest);
              CBUtil.writeStringList(fee.argTypes, dest);
              break;
            case UNPREPARED:
              PreparedQueryNotFoundException pqnfe = (PreparedQueryNotFoundException) err;
              CBUtil.writeBytes(pqnfe.id.bytes, dest);
              break;
            case ALREADY_EXISTS:
              AlreadyExistsException aee = (AlreadyExistsException) err;
              CBUtil.writeAsciiString(aee.ksName, dest);
              CBUtil.writeAsciiString(aee.cfName, dest);
              break;
            case CAS_WRITE_UNKNOWN:
              assert version.isGreaterOrEqualTo(ProtocolVersion.V5);
              CasWriteUnknownResultException cwue = (CasWriteUnknownResultException) err;
              CBUtil.writeConsistencyLevel(cwue.consistency, dest);
              dest.writeInt(cwue.received);
              dest.writeInt(cwue.blockFor);
              break;
            default:
              // Other errors: nothing more than code + message
          }
        }

        @Override
        public int encodedSize(ErrorMessage msg, ProtocolVersion version) {
          PersistenceException err = getBackwardsCompatibleException(msg, version);
          int size = 4 + CBUtil.sizeOfString(errorString(err));
          switch (err.code()) {
            case UNAVAILABLE:
              UnavailableException ue = (UnavailableException) err;
              size += CBUtil.sizeOfConsistencyLevel(ue.consistency) + 8;
              break;
            case WRITE_FAILURE:
            case READ_FAILURE:
              {
                RequestFailureException rfe = (RequestFailureException) err;

                size += CBUtil.sizeOfConsistencyLevel(rfe.consistency) + 4 + 4 + 4;
                if (err.code() == ExceptionCode.WRITE_FAILURE)
                  size +=
                      CBUtil.sizeOfAsciiString(((WriteFailureException) rfe).writeType.toString());
                else size += 1;

                if (version.isGreaterOrEqualTo(ProtocolVersion.V5)) {
                  for (Map.Entry<InetAddressAndPort, RequestFailureReason> entry :
                      rfe.failureReasonByEndpoint.entrySet()) {
                    size += CBUtil.sizeOfInetAddr(entry.getKey().address);
                    size += 2; // RequestFailureReason code
                  }
                }
              }
              break;
            case WRITE_TIMEOUT:
            case READ_TIMEOUT:
              RequestTimeoutException rte = (RequestTimeoutException) err;
              boolean isWrite = err.code() == ExceptionCode.WRITE_TIMEOUT;
              size += CBUtil.sizeOfConsistencyLevel(rte.consistency) + 8;
              if (isWrite)
                size +=
                    CBUtil.sizeOfAsciiString(((WriteTimeoutException) rte).writeType.toString());
              else size += 1;

              // CasWriteTimeoutException already implies protocol V5, but double check to be safe.
              if (isWrite
                  && version.isGreaterOrEqualTo(ProtocolVersion.V5)
                  && rte instanceof CasWriteTimeoutException)
                size += 2; // CasWriteTimeoutException appends a short for contentions occured.
              break;
            case FUNCTION_FAILURE:
              FunctionExecutionException fee = (FunctionExecutionException) msg.error;
              size += CBUtil.sizeOfAsciiString(fee.functionName.keyspace);
              size += CBUtil.sizeOfAsciiString(fee.functionName.name);
              size += CBUtil.sizeOfStringList(fee.argTypes);
              break;
            case UNPREPARED:
              PreparedQueryNotFoundException pqnfe = (PreparedQueryNotFoundException) err;
              size += CBUtil.sizeOfBytes(pqnfe.id.bytes);
              break;
            case ALREADY_EXISTS:
              AlreadyExistsException aee = (AlreadyExistsException) err;
              size += CBUtil.sizeOfAsciiString(aee.ksName);
              size += CBUtil.sizeOfAsciiString(aee.cfName);
              break;
            case CAS_WRITE_UNKNOWN:
              assert version.isGreaterOrEqualTo(ProtocolVersion.V5);
              CasWriteUnknownResultException cwue = (CasWriteUnknownResultException) err;
              size +=
                  CBUtil.sizeOfConsistencyLevel(cwue.consistency)
                      + 4
                      + 4; // receivedFor: 4, blockFor: 4
              break;
            default:
              // Other errors: nothing more than code + message
          }
          return size;
        }
      };

  /** The error's message, cut to a prefix that {@link CBUtil#writeString} accepts. */
  private static String errorString(PersistenceException err) {
    String message = err.getMessage();
    return message == null ? "" : CBUtil.truncateString(message, FBUtilities.MAX_UNSIGNED_SHORT);
  }

  private static PersistenceException getBackwardsCompatibleException(
      ErrorMessage msg, ProtocolVersion version) {
    if (version.isSmallerThan(ProtocolVersion.V4)) {
      switch (msg.error.code()) {
        case READ_FAILURE:
          ReadFailureException rfe = (ReadFailureException) msg.error;
          return new ReadTimeoutException(
              rfe.consistency, rfe.received, rfe.blockFor, rfe.dataPresent);
        case WRITE_FAILURE:
          WriteFailureException wfe = (WriteFailureException) msg.error;
          return new WriteTimeoutException(
              wfe.writeType, wfe.consistency, wfe.received, wfe.blockFor);
        case FUNCTION_FAILURE:
        case CDC_WRITE_FAILURE:
          return new InvalidRequestException(msg.toString());
        default: // fall through
      }
    }

    if (version.isSmallerThan(ProtocolVersion.V5)) {
      switch (msg.error.code()) {
        case WRITE_TIMEOUT:
          if (msg.error instanceof CasWriteTimeoutException) {
            CasWriteTimeoutException cwte = (CasWriteTimeoutException) msg.error;
            return new WriteTimeoutException(
                WriteType.CAS, cwte.consistency, cwte.received, cwte.blockFor);
          }
          break;
        case CAS_WRITE_UNKNOWN:
          CasWriteUnknownResultException cwue = (CasWriteUnknownResultException) msg.error;
          return new WriteTimeoutException(
              WriteType.CAS, cwue.consistency, cwue.received, cwue.blockFor);
        default: // fall through
      }
    }

    return msg.error;
  }

  // We need to figure error codes out (#3979)
  public final PersistenceException error;

  private ErrorMessage(PersistenceException error) {
    super(Message.Type.ERROR);
    this.error = error;
  }

  private ErrorMessage(PersistenceException error, int streamId) {
    this(error);
    setStreamId(streamId);
    this.warnings = error.warnings();
  }

  public static final int UNSET_STREAM_ID = Integer.MIN_VALUE;

  public static final class WithStreamId {
    public final ErrorMessage message;
    public final int streamId;

    private WithStreamId(ErrorMessage message, int streamId) {
      this.message = message;
      this.streamId = streamId;
    }

    public boolean hasStreamId() {
      return streamId != UNSET_STREAM_ID;
    }
  }

  public static ErrorMessage fromException(Throwable e) {
    return fromException(e, null);
  }

  /**
   * @param e the exception
   * @param unexpectedExceptionHandler a callback for handling unexpected exceptions. If null, or if
   *     this returns false, the error is logged at ERROR level via sl4fj
   */
  public static ErrorMessage fromException(
      Throwable e, Predicate<Throwable> unexpectedExceptionHandler) {
    return fromExceptionWithStreamId(e, unexpectedExceptionHandler).message;
  }

  public static WithStreamId fromExceptionWithStreamId(
      Throwable e, Predicate<Throwable> unexpectedExceptionHandler) {
    int streamId = UNSET_STREAM_ID;

    // Netty will wrap exceptions during decoding in a CodecException. If the cause was one of our
    // ProtocolExceptions
    // or some other internal exception, extract that and use it.
    if (e instanceof CodecException) {
      Throwable cause = e.getCause();
      if (cause != null) {
        if (cause instanceof WrappedException) {
          streamId = ((WrappedException) cause).streamId;
          e = cause.getCause();
        } else if (cause instanceof PersistenceException) {
          e = cause;
        }
      }
    } else if (e instanceof WrappedException) {
      streamId = ((WrappedException) e).streamId;
      e = e.getCause();
    }

    int messageStreamId = streamId == UNSET_STREAM_ID ? 0 : streamId;

    if (e instanceof PersistenceException) {
      ErrorMessage message = new ErrorMessage((PersistenceException) e, messageStreamId);
      if (e instanceof ProtocolException) {
        // if the driver attempted to connect with a protocol version not supported then
        // respond with the appropiate version, see ProtocolVersion.decode()
        ProtocolVersion forcedProtocolVersion = ((ProtocolException) e).getForcedProtocolVersion();
        if (forcedProtocolVersion != null) message.forcedProtocolVersion = forcedProtocolVersion;
      }
      message.setTracingId(((PersistenceException) e).tracingId());
      return new WithStreamId(message, streamId);
    }

    // Unexpected exception
    if (unexpectedExceptionHandler == null || !unexpectedExceptionHandler.apply(e))
      logger.error("Unexpected exception during request", e);

    return new WithStreamId(new ErrorMessage(new ServerError(e), messageStreamId), streamId);
  }

  @Override
  public String toString() {
    return "ERROR " + error.code() + ": " + error.getMessage();
  }

  public static RuntimeException wrap(Throwable t, int streamId) {
    return new WrappedException(t, streamId);
  }

  public static class WrappedException extends RuntimeException {
    private final int streamId;

    public WrappedException(Throwable cause, int streamId) {
      super(cause);
      this.streamId = streamId;
    }

    @VisibleForTesting
    public int getStreamId() {
      return this.streamId;
    }
  }
}
