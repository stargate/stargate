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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.cassandra.stargate.exceptions.ConfigurationException;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.Envelope;
import org.apache.cassandra.stargate.transport.internal.TransportDescriptor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class StartupMessageTest {

  @AfterEach
  public void clearProperties() {
    System.clearProperty(StartupMessage.STARTUP_CLIENT_OPTION_MAX_COUNT_PROP);
    System.clearProperty(StartupMessage.STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH_PROP);
    System.clearProperty(StartupMessage.STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH_PROP);
  }

  @Test
  public void testTooManyEntriesRejected() {
    Map<String, String> options = new HashMap<>();
    for (int i = 0; i < 65; i++) options.put("KEY_" + i, "value");

    assertThatThrownBy(() -> StartupMessage.validateOptions(options))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("Too many startup options");
  }

  @Test
  public void testKeyTooLongRejected() {
    assertThatThrownBy(
            () -> StartupMessage.validateOptions(Collections.singletonMap("a".repeat(257), "v")))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("exceeds maximum byte length");
  }

  @Test
  public void testValueTooLongRejected() {
    assertThatThrownBy(
            () -> StartupMessage.validateOptions(Collections.singletonMap("KEY", "b".repeat(1025))))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("exceeds maximum byte length");
  }

  @Test
  public void testMultiByteUtf8LengthCheckedByBytes() {
    // 2-byte UTF-8 character repeated 129 times = 258 bytes > 256 byte key limit
    assertThatThrownBy(
            () ->
                StartupMessage.validateOptions(Collections.singletonMap("\u00e9".repeat(129), "v")))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("exceeds maximum byte length");
  }

  @Test
  public void testControlAndNewlineCharactersRejected() {
    assertThatThrownBy(
            () -> StartupMessage.validateOptions(Collections.singletonMap("KEY", "val\nue")))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("newline");

    assertThatThrownBy(
            () -> StartupMessage.validateOptions(Collections.singletonMap("KEY\r", "val")))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("newline");

    assertThatThrownBy(
            () -> StartupMessage.validateOptions(Collections.singletonMap("KEY", "val\u0001")))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("forbidden control or formatting character");

    assertThatThrownBy(
            () -> StartupMessage.validateOptions(Collections.singletonMap("KEY", "val\u200b")))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("forbidden control or formatting character");

    // tab is allowed
    StartupMessage.validateOptions(Collections.singletonMap("KEY", "val\tue"));
  }

  @Test
  public void testNegativeLimitMeansUnlimited() {
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_MAX_COUNT_PROP, "-1");
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH_PROP, "-1");
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH_PROP, "-1");

    Map<String, String> options = new HashMap<>();
    for (int i = 0; i < 70; i++) options.put("K".repeat(300) + i, "V".repeat(1200));
    StartupMessage.validateOptions(options);

    assertThat(StartupMessage.maxEncodedSize())
        .isEqualTo(TransportDescriptor.getNativeTransportMaxFrameSize());
  }

  @Test
  public void testMaxSizeStartupFitsWithinMaxEncodedSize() {
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_MAX_COUNT_PROP, "4");
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH_PROP, "8");
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH_PROP, "12");

    Map<String, String> maxOptions = new HashMap<>();
    for (int i = 0; i < 4; i++) maxOptions.put("K".repeat(7) + i, "V".repeat(12));
    StartupMessage msg = new StartupMessage(maxOptions);
    ByteBuf buf = Unpooled.buffer();
    try {
      StartupMessage.codec.encode(msg, buf, ProtocolVersion.V5);
      long encodedTotal = Envelope.Header.LENGTH + buf.readableBytes();
      assertThat(encodedTotal).isEqualTo(StartupMessage.maxEncodedSize());
    } finally {
      buf.release();
    }
  }

  @Test
  public void testInvalidLimitPropertyFailsConfigValidation() {
    System.setProperty(StartupMessage.STARTUP_CLIENT_OPTION_MAX_COUNT_PROP, "not-a-number");
    assertThatThrownBy(TransportDescriptor::applySimpleConfig)
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining(StartupMessage.STARTUP_CLIENT_OPTION_MAX_COUNT_PROP);
  }
}
