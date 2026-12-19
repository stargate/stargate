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

import io.netty.buffer.ByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import org.apache.cassandra.net.FrameEncoderCrc;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.utils.memory.BufferPool;
import org.apache.cassandra.utils.memory.BufferPools;
import org.junit.jupiter.api.Test;

public class CQLConnectionTest {
  @Test
  public void errorFramePayloadIsHandedOffAndNotReleasedByHandler() {
    EmbeddedChannel channel =
        new EmbeddedChannel() {
          @Override
          protected SocketAddress remoteAddress0() {
            return new InetSocketAddress("127.0.0.1", 9042);
          }
        };
    BufferPool pool = BufferPools.forNetworking();
    long used = pool.usedSizeInBytes();
    channel
        .pipeline()
        .addLast(FrameEncoderCrc.instance)
        .addLast(
            ExceptionHandlers.postV5Handler(
                FrameEncoderCrc.instance.allocator(), ProtocolVersion.V5))
        .fireExceptionCaught(ProtocolException.toFatalException(new ProtocolException("boom")));

    // the written frame holds the payload's buffer until it is released
    ByteBuf frame = channel.readOutbound();
    assertThat(frame).isNotNull();
    assertThat(pool.usedSizeInBytes()).isGreaterThan(used);
    frame.release();
    assertThat(pool.usedSizeInBytes()).isEqualTo(used);
  }
}
