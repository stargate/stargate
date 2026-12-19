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

import io.netty.channel.Channel;
import io.netty.channel.EventLoop;
import io.netty.util.AttributeKey;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.ServerError;
import org.apache.cassandra.stargate.transport.internal.Flusher.FlushItem;
import org.apache.cassandra.stargate.transport.internal.messages.ErrorMessage;
import org.apache.cassandra.stargate.transport.internal.messages.EventMessage;
import org.apache.cassandra.utils.NoSpamLogger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Dispatcher {
  // Cassandra {4.0.10} Call processRequest directly
  /*private static final LocalAwareExecutorService requestExecutor =
  SHARED.newExecutor(
      TransportDescriptor.getNativeTransportMaxThreads(),
      TransportDescriptor::setNativeTransportMaxThreads,
      "transport",
      "Native-Transport-Requests");*/

  private static final Logger logger = LoggerFactory.getLogger(Dispatcher.class);

  private static final ConcurrentMap<EventLoop, Flusher> flusherLookup = new ConcurrentHashMap<>();
  private final boolean useLegacyFlusher;

  /**
   * Takes a Channel, Request and the Response produced by processRequest and outputs a FlushItem
   * appropriate for the pipeline, which is specific to the protocol version. V5 and above will
   * produce FlushItem.Framed instances whereas earlier versions require FlushItem.Unframed. The
   * instances of these FlushItem subclasses are specialized to release resources in the right way
   * for the specific pipeline that produced them.
   */
  // TODO parameterize with FlushItem subclass
  interface FlushItemConverter {
    FlushItem<?> toFlushItem(Channel channel, Message.Request request, Message.Response response);
  }

  public Dispatcher(boolean useLegacyFlusher) {
    this.useLegacyFlusher = useLegacyFlusher;
  }

  public void dispatch(Channel channel, Message.Request request, FlushItemConverter forFlusher) {
    // requestExecutor.submit(() -> processRequest(channel, request, forFlusher));
    processRequest(channel, request, forFlusher);
  }

  /**
   * Note: this method may be executed on the netty event loop, during initial protocol negotiation
   */
  static CompletableFuture<Message.Response> processRequest(
      ServerConnection connection, Message.Request request) {
    try {
      long queryStartNanoTime = System.nanoTime();
      if (connection.getVersion().isGreaterOrEqualTo(ProtocolVersion.V4))
        ClientWarn.instance.captureWarnings();
      // Cassandra {4.0.10} patched to not get queryState
      connection.validateNewMessage(request.type, connection.getVersion());

      Message.logger.trace("Received: {}, v={}", request, connection.getVersion());
      connection.requests.inc();
      CompletableFuture<? extends Message.Response> res = request.execute(queryStartNanoTime);
      return res.thenApply(
          response -> {
            // Cassandra {4.0.10} Added metrics
            connection.getConnectionMetrics().markRequestProcessed();
            response.setStreamId(request.getStreamId());
            response.attach(connection);
            connection.applyStateTransition(request.type, response.type);
            return response;
          });
    } catch (Throwable t) {
      logger.trace("Unexpected error while processing request", t);
      return CompletableFuture.failedFuture(t);
    } finally {
      ClientWarn.instance.resetWarnings();
    }
  }

  /** Note: this method is not expected to execute on the netty event loop. */
  void processRequest(Channel channel, Message.Request request, FlushItemConverter forFlusher) {
    final CompletableFuture<? extends Message.Response> response;
    final ServerConnection connection;
    try {
      assert request.connection() instanceof ServerConnection;
      connection = (ServerConnection) request.connection();
      response = processRequest(connection, request);
      // Cassandra {4.0.10} Patched to support async responses
      response.whenComplete(
          (res, error) -> {
            FlushItem<?> toFlush;
            if (error != null) {
              if (error instanceof ExecutionException) error = error.getCause();
              if (error instanceof CompletionException) error = error.getCause();
              ExceptionHandlers.UnexpectedChannelExceptionHandler handler =
                  new ExceptionHandlers.UnexpectedChannelExceptionHandler(channel, true);
              ErrorMessage errorMessage = ErrorMessage.fromException(error, handler);
              errorMessage.setStreamId(request.getStreamId());
              toFlush = toFlushItem(forFlusher, channel, request, errorMessage);
            } else {
              toFlush = toFlushItem(forFlusher, channel, request, res);
            }
            flush(toFlush);
          });
      Message.logger.trace("Responding: {}, v={}", response, connection.getVersion());
    } catch (Throwable t) {
      Message.logger.error(
          "Exception thrown when processing request? This may leak resources... ", t);
      // Cassandra {4.0.10} Patched as per stargate
      // JVMStabilityInspector.inspectThrowable(t);
    } finally {
      ClientWarn.instance.resetWarnings();
    }
  }

  /**
   * Answers the request with a server error if its response can't be encoded, as the flush item is
   * what releases the request. The fallback encodes only a fixed error code and message.
   */
  private static FlushItem<?> toFlushItem(
      FlushItemConverter forFlusher,
      Channel channel,
      Message.Request request,
      Message.Response response) {
    try {
      return forFlusher.toFlushItem(channel, request, response);
    } catch (Throwable t) {
      NoSpamLogger.log(
          logger,
          NoSpamLogger.Level.ERROR,
          1,
          TimeUnit.MINUTES,
          "Failed to encode the response to a {} request",
          request.type,
          t);
      ErrorMessage error =
          ErrorMessage.fromException(new ServerError("Failed to encode the response"));
      error.setStreamId(request.getStreamId());
      error.attach(request.connection());
      return forFlusher.toFlushItem(channel, request, error);
    }
  }

  private void flush(FlushItem<?> item) {
    EventLoop loop = item.channel.eventLoop();
    Flusher flusher = flusherLookup.get(loop);
    if (flusher == null) {
      Flusher created = useLegacyFlusher ? Flusher.legacy(loop) : Flusher.immediate(loop);
      Flusher alt = flusherLookup.putIfAbsent(loop, flusher = created);
      if (alt != null) flusher = alt;
    }

    flusher.enqueue(item);
    flusher.start();
  }

  public static void shutdown() {
    // Cassandra {4.0.10} Patched to not shutdown requestExecutor
    /*if (requestExecutor != null)
    {
        requestExecutor.shutdown();
    }*/
  }

  /**
   * Dispatcher for EventMessages. In {link Server.ConnectionTracker#send(Event)}, the strategy for
   * delivering events to registered clients is dependent on protocol version and the configuration
   * of the pipeline. For v5 and newer connections, the event message is encoded into an Envelope,
   * wrapped in a FlushItem and then delivered via the pipeline's flusher, in a similar way to a
   * Response returned from {@link #processRequest(Channel, Message.Request, FlushItemConverter)}.
   * It's worth noting that events are not generally fired as a direct response to a client request,
   * so this flush item has a null request attribute. The dispatcher itself is created when the
   * pipeline is first configured during protocol negotiation and is attached to the channel for
   * later retrieval.
   *
   * <p>Pre-v5 connections simply write the EventMessage directly to the pipeline.
   */
  static final AttributeKey<Consumer<EventMessage>> EVENT_DISPATCHER =
      AttributeKey.valueOf("EVTDISP");

  Consumer<EventMessage> eventDispatcher(
      final Channel channel,
      final ProtocolVersion version,
      final FrameEncoder.PayloadAllocator allocator) {
    return eventMessage -> {
      Envelope envelope;
      try {
        envelope = eventMessage.encode(version);
      } catch (Throwable t) {
        // dropped: throwing would stop delivery to the remaining channels and fail the notifier
        NoSpamLogger.log(
            logger,
            NoSpamLogger.Level.ERROR,
            1,
            TimeUnit.MINUTES,
            "Failed to encode a {} event",
            eventMessage.event.type,
            t);
        return;
      }
      flush(new FlushItem.Framed(channel, envelope, null, allocator, f -> f.response.release()));
    };
  }
}
