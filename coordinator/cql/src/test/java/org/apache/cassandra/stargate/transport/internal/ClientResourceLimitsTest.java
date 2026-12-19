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

import static org.apache.cassandra.stargate.transport.internal.CQLConnectionTest.options;
import static org.apache.cassandra.stargate.transport.internal.CQLConnectionTest.startedChannel;
import static org.apache.cassandra.stargate.transport.internal.CqlTestChannel.PEER;
import static org.assertj.core.api.Assertions.assertThat;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import org.apache.cassandra.net.ResourceLimits;
import org.apache.cassandra.stargate.exceptions.OverloadedException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.CqlTestChannel.HoldingConfigurator;
import org.apache.cassandra.stargate.transport.internal.messages.ErrorMessage;
import org.apache.cassandra.stargate.transport.internal.messages.StartupMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class ClientResourceLimitsTest {
  private static final long LOW_LIMIT = 1024 * 1024;
  private static final long HIGH_LIMIT = 1024 * 1024 * 1024;

  private long endpointLimit;
  private long globalLimit;
  private int queueCapacity;

  @BeforeEach
  public void setup() {
    CqlTestChannel.configure();
    endpointLimit = ClientResourceLimits.getEndpointLimit();
    globalLimit = ClientResourceLimits.getGlobalLimit();
    queueCapacity = TransportDescriptor.getNativeTransportReceiveQueueCapacityInBytes();
    // a V5 connection takes capacity from the endpoint and global limits once its own queue is full
    TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
    ClientResourceLimits.setGlobalLimit(LOW_LIMIT);
    ClientResourceLimits.setEndpointLimit(LOW_LIMIT);
  }

  @AfterEach
  public void tearDown() {
    ClientResourceLimits.setEndpointLimit(endpointLimit);
    ClientResourceLimits.setGlobalLimit(globalLimit);
    TransportDescriptor.setNativeTransportReceiveQueueCapacityInBytes(queueCapacity);
  }

  @Test
  public void testWaitingRequestResumesWhenLimitIsRaised() throws Exception {
    // waiting on the global limit
    ClientResourceLimits.setEndpointLimit(HIGH_LIMIT);
    raiseLimitTest(() -> ClientResourceLimits.setGlobalLimit(HIGH_LIMIT));

    // waiting on the endpoint limit
    ClientResourceLimits.setEndpointLimit(LOW_LIMIT);
    ClientResourceLimits.setGlobalLimit(HIGH_LIMIT);
    raiseLimitTest(() -> ClientResourceLimits.setEndpointLimit(HIGH_LIMIT));
  }

  private void raiseLimitTest(Runnable raiseLimit) throws Exception {
    ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(PEER);
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = startedChannel(configurator);
    long held = 0;
    try {
      held = LOW_LIMIT * 2 / 3;
      allocator.allocate(held);

      channel.send(options(1, (int) (LOW_LIMIT * 2 / 3)));
      assertThat(configurator.held).isEmpty();

      raiseLimit.run();
      channel.runPendingTasks();
      assertThat(configurator.held).hasSize(1);
    } finally {
      if (held > 0) allocator.release(held);
      configurator.releaseAll();
      channel.close();
      allocator.release();
    }
  }

  @Test
  public void testWaitingRequestResumesWhenPreV5RequestReleasesItsBytes() throws Exception {
    // the request waits for global capacity
    ClientResourceLimits.setEndpointLimit(HIGH_LIMIT);
    preV5ReleaseTest();

    // the request waits for endpoint capacity
    ClientResourceLimits.setEndpointLimit(LOW_LIMIT);
    ClientResourceLimits.setGlobalLimit(HIGH_LIMIT);
    preV5ReleaseTest();
  }

  private void preV5ReleaseTest() throws Exception {
    // bytes in flight held and released through the endpoint's allocator, as a V4 request holds
    // them
    ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(PEER);
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = startedChannel(configurator);
    long held = 0;
    try {
      held = LOW_LIMIT * 2 / 3;
      allocator.allocate(held);

      channel.send(options(1, (int) (LOW_LIMIT * 2 / 3)));
      assertThat(configurator.held).isEmpty();

      allocator.release(held);
      held = 0;
      channel.runPendingTasks();
      assertThat(configurator.held).hasSize(1);
    } finally {
      if (held > 0) allocator.release(held);
      configurator.releaseAll();
      channel.close();
      allocator.release();
    }
  }

  @Test
  public void testWaitingRequestResumesWhenPreV5AllocationFailsOnEndpoint() throws Exception {
    // a V5 request waits for global capacity that another endpoint's pre-V5 request holds until its
    // own endpoint limit refuses it
    ClientResourceLimits.setGlobalLimit(LOW_LIMIT * 2);
    ClientResourceLimits.Allocator other =
        ClientResourceLimits.getAllocatorForEndpoint(InetAddress.getByName("127.0.0.2"));
    ResourceLimits.Limit global =
        new ClientResourceLimits.ResourceProvider.Default(other).globalLimit();
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = startedChannel(configurator);
    long otherHeld = 0;
    long held = 0;
    try {
      otherHeld = LOW_LIMIT;
      other.allocate(otherHeld);
      held = LOW_LIMIT * 2 / 3;
      global.allocate(held);

      channel.send(options(1, (int) (LOW_LIMIT * 2 / 3)));
      assertThat(configurator.held).isEmpty();

      global.release(held);
      held = 0;
      assertThat(other.tryAllocate(1)).isEqualTo(ResourceLimits.Outcome.INSUFFICIENT_ENDPOINT);
      channel.runPendingTasks();
      assertThat(configurator.held).hasSize(1);
    } finally {
      if (held > 0) global.release(held);
      if (otherHeld > 0) other.release(otherHeld);
      other.release();
      configurator.releaseAll();
      channel.close();
    }
  }

  @Test
  public void testOverloadedV4RequestReleasesItsBuffer() throws Exception {
    HoldingConfigurator configurator = new HoldingConfigurator();
    CqlTestChannel channel = new CqlTestChannel(configurator);
    try {
      Map<String, String> options = CqlTestChannel.startupOptions();
      options.put(StartupMessage.THROW_ON_OVERLOAD, "1");
      channel.startup(ProtocolVersion.V4, options);
      ClientResourceLimits.setEndpointLimit(10);

      ByteBuffer request = CqlTestChannel.bytes(options(1, 100, ProtocolVersion.V4));
      ByteBuf in = Unpooled.directBuffer(request.remaining()).writeBytes(request);
      channel.writeInbound(in);
      channel.runPendingTasks();

      List<Message.Response> responses = channel.responses();
      assertThat(responses).hasSize(1);
      assertThat(((ErrorMessage) responses.get(0)).error).isInstanceOf(OverloadedException.class);
      assertThat(in.refCnt()).isEqualTo(0);
    } finally {
      configurator.releaseAll();
      channel.close();
    }
  }
}
