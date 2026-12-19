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
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.netty.buffer.Unpooled;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.messages.ErrorMessage;
import org.junit.jupiter.api.Test;

public class ProtocolErrorTest {
  @Test
  public void testInvalidProtocolVersionIsAnsweredOnItsStream() {
    // an unsupported version with a complete header
    assertWrapped(new byte[] {7, 0, 0, 0x2a, 0x05, 0, 0, 0, 0}, 0x2a, "Invalid or unsupported");
  }

  @Test
  public void decodeRecoversSingleByteStreamIdForOldProtocolVersions() {
    // protocol versions 1 and 2 use an 8-byte header with a single-byte stream id
    assertWrapped(new byte[] {1, 0, 0x07, 0x01, 0, 0, 0, 0}, 0x07, "Invalid or unsupported");
    assertWrapped(new byte[] {2, 0, 0x09, 0x01, 0, 0, 0, 0}, 0x09, "Invalid or unsupported");
  }

  @Test
  public void testBetaVersionWithoutFlagIsAnsweredOnItsStream() {
    assertWrapped(
        new byte[] {(byte) ProtocolVersion.V6.asInt(), 0, 0, 0x2a, 0x05, 0, 0, 0, 0},
        0x2a,
        "USE_BETA flag is unset");
  }

  private static void assertWrapped(byte[] bytes, int streamId, String error) {
    Envelope.Decoder decoder = new Envelope.Decoder(v -> true);
    ErrorMessage.WrappedException e =
        catchThrowableOfType(
            () -> decoder.decode(Unpooled.wrappedBuffer(bytes)),
            ErrorMessage.WrappedException.class);
    assertThat(e).isNotNull();
    assertThat(e.getStreamId()).isEqualTo(streamId);
    assertThat(e.getCause()).isInstanceOf(ProtocolException.class).hasMessageContaining(error);
  }
}
