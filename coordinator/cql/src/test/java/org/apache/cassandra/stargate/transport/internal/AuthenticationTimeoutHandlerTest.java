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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.embedded.EmbeddedChannel;
import io.stargate.db.Persistence;
import java.net.InetAddress;
import java.util.concurrent.TimeUnit;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.messages.AuthResponse;
import org.apache.cassandra.stargate.transport.internal.messages.StartupMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class AuthenticationTimeoutHandlerTest {
  private static final long AUTH_TIMEOUT_MS = 100L;
  private long originalAuthTimeout;

  @BeforeAll
  public static void setUpClass() {
    CqlTestChannel.configure();
  }

  @BeforeEach
  public void setUp() {
    originalAuthTimeout = TransportDescriptor.nativeTransportAuthTimeout();
    TransportDescriptor.setNativeTransportAuthTimeout(AUTH_TIMEOUT_MS);
  }

  @AfterEach
  public void tearDown() {
    TransportDescriptor.setNativeTransportAuthTimeout(originalAuthTimeout);
  }

  @Test
  public void testConnectionIsClosedAtTheDeadlineAndNotBefore() throws Exception {
    EmbeddedChannel channel = newChannelWithHandler(200L);
    double timeoutsBefore = authTimeouts();

    assertThat(channel.runScheduledPendingTasks()).isPositive();
    assertThat(channel.isOpen()).isTrue();
    assertThat(authTimeouts()).isEqualTo(timeoutsBefore);

    awaitScheduledTasks(channel);
    assertThat(channel.isOpen()).isFalse();
    assertThat(authTimeouts()).isEqualTo(timeoutsBefore + 1);
  }

  @Test
  public void testConnectionWhichIsStillAuthenticatingIsClosed() throws Exception {
    EmbeddedChannel channel = newChannelWithHandler(AUTH_TIMEOUT_MS);
    setConnectionInStage(channel, ConnectionStage.AUTHENTICATING);

    awaitScheduledTasks(channel);

    assertThat(channel.isOpen()).isFalse();
  }

  /**
   * The stage becomes READY on a request thread and the handler is removed later on the event loop.
   * A timeout firing in between must not close a connection which has authenticated.
   */
  @Test
  public void testTimeoutKeepsConnectionWhichIsReadyButHandlerIsNotRemovedYet() throws Exception {
    EmbeddedChannel channel = newChannelWithHandler(AUTH_TIMEOUT_MS);
    setConnectionInStage(channel, ConnectionStage.READY);
    double timeoutsBefore = authTimeouts();

    awaitScheduledTasks(channel);

    assertThat(channel.isOpen()).isTrue();
    assertThat(authTimeouts()).isEqualTo(timeoutsBefore);
    channel.close();
  }

  @Test
  public void testInboundActivityDoesNotResetTimeout() throws Exception {
    EmbeddedChannel channel = newChannelWithHandler(AUTH_TIMEOUT_MS);

    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (channel.isOpen() && System.nanoTime() < deadline) {
      channel.writeInbound("activity");
      channel.runScheduledPendingTasks();
      Thread.sleep(15);
    }

    assertThat(channel.isOpen()).isFalse();
  }

  @Test
  public void testCompletedAuthenticationCancelsTimeout() {
    AuthenticationTimeoutHandler handler = new AuthenticationTimeoutHandler(AUTH_TIMEOUT_MS);
    EmbeddedChannel channel = new EmbeddedChannel(handler);

    handler.markAuthenticationComplete(channel.pipeline().context(handler));

    assertThat(channel.pipeline().get(AuthenticationTimeoutHandler.class)).isNull();
    assertThat(channel.runScheduledPendingTasks()).isEqualTo(-1);
    assertThat(channel.isOpen()).isTrue();
    channel.close();
  }

  @Test
  public void testClosedConnectionCancelsTimeout() throws Exception {
    EmbeddedChannel channel = newChannelWithHandler(AUTH_TIMEOUT_MS);
    double timeoutsBefore = authTimeouts();

    channel.close();

    assertThat(channel.runScheduledPendingTasks()).isEqualTo(-1);
    assertThat(authTimeouts()).isEqualTo(timeoutsBefore);
  }

  @Test
  public void testHandlerIsInstalledOnlyWhenTimeoutIsEnabled() {
    PipelineConfigurator configurator = CqlTestChannel.newConfigurator();
    Connection.Factory connectionFactory =
        (channel, proxy, version) -> {
          throw new AssertionError();
        };

    TransportDescriptor.setNativeTransportAuthTimeout(AUTH_TIMEOUT_MS);
    EmbeddedChannel enabled = new EmbeddedChannel();
    configurator.configureInitialPipeline(enabled, connectionFactory, v -> true);
    assertThat(enabled.pipeline().get(AuthenticationTimeoutHandler.class)).isNotNull();
    enabled.close();

    TransportDescriptor.setNativeTransportAuthTimeout(0);
    EmbeddedChannel disabled = new EmbeddedChannel();
    configurator.configureInitialPipeline(disabled, connectionFactory, v -> true);
    assertThat(disabled.pipeline().get(AuthenticationTimeoutHandler.class)).isNull();
    disabled.close();
  }

  @Test
  public void testTimeoutReleasesStartupAllocationWhenResponseIsNotWritten() throws Exception {
    InetAddress peer = InetAddress.getByName("127.0.0.2");
    Persistence persistence = authPersistence();
    EmbeddedChannel channel = newPipelineChannel(peer, persistence, true);

    ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(peer);
    Envelope startup =
        new StartupMessage(CqlTestChannel.startupOptions()).encode(ProtocolVersion.V5);
    long startupBytes = startup.header.bodySizeInBytes;
    channel.writeInbound(Unpooled.wrappedBuffer(startup.encodeHeader(), startup.body));
    channel.runPendingTasks();
    assertThat(allocator.endpointUsing()).isEqualTo(startupBytes);

    awaitScheduledTasks(channel);

    assertThat(channel.isOpen()).isFalse();
    assertThat(allocator.endpointUsing()).isEqualTo(0);
    // releasing the last reference removes the allocator, so the next lookup creates a new one
    allocator.release();
    ClientResourceLimits.Allocator next = ClientResourceLimits.getAllocatorForEndpoint(peer);
    next.release();
    assertThat(next).isNotSameAs(allocator);
  }

  @Test
  public void testSuccessfulStartupWithoutAuthRemovesHandler() throws Exception {
    Persistence persistence = CqlTestChannel.persistence();
    EmbeddedChannel channel = newPipelineChannel(CqlTestChannel.PEER, persistence, false);
    assertThat(channel.pipeline().get(AuthenticationTimeoutHandler.class)).isNotNull();

    Envelope startup =
        new StartupMessage(CqlTestChannel.startupOptions()).encode(ProtocolVersion.V5);
    channel.writeInbound(Unpooled.wrappedBuffer(startup.encodeHeader(), startup.body));
    channel.runPendingTasks();

    assertThat(channel.pipeline().get(AuthenticationTimeoutHandler.class)).isNull();
    assertThat(channel.runScheduledPendingTasks()).isEqualTo(-1);
    assertThat(channel.isOpen()).isTrue();
    channel.close();
  }

  @Test
  public void testSuccessfulSaslAuthenticationRemovesHandler() throws Exception {
    Persistence persistence = authPersistence();
    EmbeddedChannel channel = newPipelineChannel(CqlTestChannel.PEER, persistence, false);

    Envelope startup =
        new StartupMessage(CqlTestChannel.startupOptions()).encode(ProtocolVersion.V4);
    channel.writeInbound(Unpooled.wrappedBuffer(startup.encodeHeader(), startup.body));
    channel.runPendingTasks();

    // still authenticating, handler stays installed
    assertThat(channel.pipeline().get(AuthenticationTimeoutHandler.class)).isNotNull();

    Envelope auth = new AuthResponse(new byte[0]).encode(ProtocolVersion.V4);
    channel.writeInbound(Unpooled.wrappedBuffer(auth.encodeHeader(), auth.body));
    channel.runPendingTasks();

    assertThat(channel.pipeline().get(AuthenticationTimeoutHandler.class)).isNull();
    assertThat(channel.runScheduledPendingTasks()).isEqualTo(-1);
    assertThat(channel.isOpen()).isTrue();
    channel.close();
  }

  @Test
  public void testUnfinishedSaslAuthenticationTimesOut() throws Exception {
    Persistence persistence = authPersistence();
    EmbeddedChannel channel = newPipelineChannel(CqlTestChannel.PEER, persistence, false);

    Envelope startup =
        new StartupMessage(CqlTestChannel.startupOptions()).encode(ProtocolVersion.V4);
    channel.writeInbound(Unpooled.wrappedBuffer(startup.encodeHeader(), startup.body));
    channel.runPendingTasks();

    assertThat(channel.pipeline().get(AuthenticationTimeoutHandler.class)).isNotNull();
    awaitScheduledTasks(channel);
    assertThat(channel.isOpen()).isFalse();
  }

  private static EmbeddedChannel newPipelineChannel(
      InetAddress peer, Persistence persistence, boolean suppressFlush) throws Exception {
    return CqlTestChannel.newPipelineChannel(peer, persistence, suppressFlush);
  }

  private static Persistence authPersistence() {
    return CqlTestChannel.authPersistence();
  }

  private static EmbeddedChannel newChannelWithHandler(long timeoutMillis) throws Exception {
    EmbeddedChannel channel = new EmbeddedChannel(false, false);
    channel.pipeline().addLast(new AuthenticationTimeoutHandler(timeoutMillis));
    channel.register();
    return channel;
  }

  private static void awaitScheduledTasks(EmbeddedChannel channel) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    long remainingNanos;
    while ((remainingNanos = channel.runScheduledPendingTasks()) >= 0) {
      assertThat(System.nanoTime()).isLessThan(deadline);
      long sleepMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
      Thread.sleep(Math.min(sleepMs, 50L));
    }
    channel.runPendingTasks();
  }

  private static void setConnectionInStage(Channel channel, ConnectionStage stage) {
    ServerConnection connection = mock(ServerConnection.class);
    when(connection.stage()).thenReturn(stage);
    channel.attr(Connection.attributeKey).set(connection);
  }

  private static double authTimeouts() {
    return CqlTestChannel.METER_REGISTRY
        .get("cql.org.apache.cassandra.metrics.Client.AuthTimeout")
        .counter()
        .count();
  }
}
