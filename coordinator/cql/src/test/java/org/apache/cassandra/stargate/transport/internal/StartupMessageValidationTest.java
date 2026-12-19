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

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.messages.AuthResponse;
import org.apache.cassandra.stargate.transport.internal.messages.ErrorMessage;
import org.apache.cassandra.stargate.transport.internal.messages.StartupMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class StartupMessageValidationTest {

  @BeforeAll
  public static void setUpClass() {
    CqlTestChannel.configure();
  }

  @AfterEach
  public void clearProperties() {
    System.clearProperty(StartupMessage.STARTUP_CLIENT_OPTION_MAX_COUNT_PROP);
    System.clearProperty(StartupMessage.STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH_PROP);
    System.clearProperty(StartupMessage.STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH_PROP);
  }

  @Test
  public void testOversizedStartupRejectedInInitialPipeline() throws Exception {
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_MAX_COUNT_PROP, "2");
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH_PROP, "16");
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH_PROP, "16");

    CqlTestChannel channel = new CqlTestChannel();
    Map<String, String> options = CqlTestChannel.startupOptions();
    options.put("EXTRA", "x".repeat(100));
    StartupMessage startup = new StartupMessage(options);
    startup.setStreamId(3);
    channel.sendUnframed(startup.encode(ProtocolVersion.V5));

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(3);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("Request is too big");

    // V5 framing was not enabled after the rejected STARTUP, so a valid retry succeeds
    assertThat(channel.startup(ProtocolVersion.V5).type).isEqualTo(Message.Type.READY);
    channel.close();
  }

  @Test
  public void testOversizedStartupRejectedByExtractHeader() {
    long maxStartup = 64;
    Envelope.Decoder decoder =
        new Envelope.Decoder(
            v -> true, TransportDescriptor.getNativeTransportMaxFrameSize(), maxStartup);

    Map<String, String> options = CqlTestChannel.startupOptions();
    options.put("EXTRA", "x".repeat(100));
    StartupMessage startup = new StartupMessage(options);
    startup.setStreamId(5);
    ByteBuffer bytes = CqlTestChannel.bytes(startup.encode(ProtocolVersion.V5));

    Envelope.Decoder.HeaderExtractionResult result = decoder.extractHeader(bytes);
    assertThat(result.isSuccess()).isFalse();
    assertThat(result.streamId()).isEqualTo(5);
    assertThat(result.error())
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("Request is too big");
  }

  @Test
  public void testStartupWithCustomPayloadRejected() throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    StartupMessage startup = new StartupMessage(CqlTestChannel.startupOptions());
    startup.setStreamId(4);
    startup.setCustomPayload(Collections.singletonMap("k", ByteBuffer.wrap(new byte[] {1})));
    channel.sendUnframed(startup.encode(ProtocolVersion.V5));

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(4);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("custom payload");

    assertThat(channel.startup(ProtocolVersion.V5).type).isEqualTo(Message.Type.READY);
    channel.close();
  }

  @Test
  public void testCaseDuplicateStartupOptionsCountTowardLimit() throws Exception {
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_MAX_COUNT_PROP, "1");
    CqlTestChannel channel = new CqlTestChannel();
    Map<String, String> options = new HashMap<>();
    options.put("cql_version", "3.4.5");
    options.put("CQL_VERSION", "3.4.5");
    StartupMessage startup = new StartupMessage(options);
    startup.setStreamId(6);
    channel.sendUnframed(startup.encode(ProtocolVersion.V5));

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(responses.get(0).getStreamId()).isEqualTo(6);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("Too many startup options");
    channel.close();
  }

  @Test
  public void testDriverInfoWithheldUntilAuthenticated() throws Exception {
    EmbeddedChannel channel =
        CqlTestChannel.newPipelineChannel(
            CqlTestChannel.PEER, CqlTestChannel.authPersistence(), false);

    Map<String, String> options = CqlTestChannel.startupOptions();
    options.put(StartupMessage.DRIVER_NAME, "TestDriver");
    options.put(StartupMessage.DRIVER_VERSION, "1.2.3");
    Envelope startup = new StartupMessage(options).encode(ProtocolVersion.V4);
    channel.writeInbound(Unpooled.wrappedBuffer(startup.encodeHeader(), startup.body));
    channel.runPendingTasks();

    ServerConnection conn = (ServerConnection) channel.attr(Connection.attributeKey).get();
    ConnectedClient client = new ConnectedClient(conn);
    assertThat(client.loggedIn()).isFalse();
    assertThat(conn.clientInfo().driverInfo()).isEmpty();
    assertThat(client.asMap().get(ConnectedClient.DRIVER_NAME)).isEqualTo("undefined");
    assertThat(client.asMap().get(ConnectedClient.DRIVER_VERSION)).isEqualTo("undefined");

    Envelope auth = new AuthResponse(new byte[0]).encode(ProtocolVersion.V4);
    channel.writeInbound(Unpooled.wrappedBuffer(auth.encodeHeader(), auth.body));
    channel.runPendingTasks();

    assertThat(client.loggedIn()).isTrue();
    assertThat(conn.clientInfo().driverInfo()).isPresent();
    assertThat(client.asMap().get(ConnectedClient.DRIVER_NAME)).isEqualTo("TestDriver");
    assertThat(client.asMap().get(ConnectedClient.DRIVER_VERSION)).isEqualTo("1.2.3");
    channel.close();
  }
}
