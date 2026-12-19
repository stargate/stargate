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
import java.util.EnumSet;
import java.util.List;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.messages.ErrorMessage;
import org.junit.jupiter.api.Test;

/** Checks that a declared value length exceeding the readable bytes is rejected. */
public class CBUtilReadValueNativeProtocolTest {
  @Test
  public void testDeclaredValueLengthExceedingReadableBytesIsRejected() throws Exception {
    CqlTestChannel channel = new CqlTestChannel();
    channel.startup(ProtocolVersion.V4);
    channel.sendUnframed(
        Envelope.create(
            Message.Type.AUTH_RESPONSE,
            1,
            ProtocolVersion.V4,
            EnumSet.noneOf(Envelope.Header.Flag.class),
            Unpooled.buffer(4).writeInt(Integer.MAX_VALUE)));

    List<Message.Response> responses = channel.responses();
    assertThat(responses).hasSize(1);
    assertThat(((ErrorMessage) responses.get(0)).error)
        .hasMessageContaining("Cannot read value of length 2147483647");
    channel.close();
  }
}
