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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.cassandra.stargate.config.Config;
import org.apache.cassandra.stargate.exceptions.ConfigurationException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class TransportDescriptorTest {
  @BeforeAll
  public static void setup() {
    CqlTestChannel.configure();
  }

  @Test
  public void testNativeTransportMaxMessageSizeFollowsInFlightLimits() {
    long endpointLimit = TransportDescriptor.getNativeTransportMaxConcurrentRequestsInBytesPerIp();
    long globalLimit = TransportDescriptor.getNativeTransportMaxConcurrentRequestsInBytes();
    try {
      assertThat(TransportDescriptor.getNativeTransportMaxMessageSizeInBytes())
          .isEqualTo(
              Math.min(
                  TransportDescriptor.getNativeTransportMaxFrameSize(),
                  Math.min(endpointLimit, globalLimit)));

      TransportDescriptor.setNativeTransportMaxConcurrentRequestsInBytesPerIp(1000);
      assertThat(TransportDescriptor.getNativeTransportMaxMessageSizeInBytes()).isEqualTo(1000);

      TransportDescriptor.setNativeTransportMaxConcurrentRequestsInBytes(500);
      assertThat(TransportDescriptor.getNativeTransportMaxMessageSizeInBytes()).isEqualTo(500);
    } finally {
      TransportDescriptor.setNativeTransportMaxConcurrentRequestsInBytesPerIp(endpointLimit);
      TransportDescriptor.setNativeTransportMaxConcurrentRequestsInBytes(globalLimit);
    }
  }

  @Test
  public void testInvalidMaxMessageSizeConfigIsRejected() {
    long endpointLimit = TransportDescriptor.getNativeTransportMaxConcurrentRequestsInBytesPerIp();
    long globalLimit = TransportDescriptor.getNativeTransportMaxConcurrentRequestsInBytes();
    try {
      Config negative = new Config();
      negative.native_transport_max_message_size_in_bytes = -1L;
      assertThatThrownBy(() -> TransportDescriptor.daemonInitialization(negative))
          .isInstanceOf(ConfigurationException.class);

      Config overGlobal = new Config();
      overGlobal.native_transport_max_concurrent_requests_in_bytes = 1000;
      overGlobal.native_transport_max_concurrent_requests_in_bytes_per_ip = 2000;
      overGlobal.native_transport_max_message_size_in_bytes = 1500L;
      assertThatThrownBy(() -> TransportDescriptor.daemonInitialization(overGlobal))
          .isInstanceOf(ConfigurationException.class);

      Config overPerIp = new Config();
      overPerIp.native_transport_max_concurrent_requests_in_bytes = 2000;
      overPerIp.native_transport_max_concurrent_requests_in_bytes_per_ip = 1000;
      overPerIp.native_transport_max_message_size_in_bytes = 1500L;
      assertThatThrownBy(() -> TransportDescriptor.daemonInitialization(overPerIp))
          .isInstanceOf(ConfigurationException.class);
    } finally {
      Config restore = new Config();
      restore.native_transport_max_concurrent_requests_in_bytes = globalLimit;
      restore.native_transport_max_concurrent_requests_in_bytes_per_ip = endpointLimit;
      TransportDescriptor.daemonInitialization(restore);
    }
  }

  @Test
  public void testConfiguredMaxMessageSizeRestoredWhenInFlightLimitsRaised() {
    long endpointLimit = TransportDescriptor.getNativeTransportMaxConcurrentRequestsInBytesPerIp();
    long globalLimit = TransportDescriptor.getNativeTransportMaxConcurrentRequestsInBytes();
    try {
      Config config = new Config();
      config.native_transport_max_message_size_in_bytes = 2000L;
      config.native_transport_max_concurrent_requests_in_bytes = 4000;
      config.native_transport_max_concurrent_requests_in_bytes_per_ip = 4000;
      TransportDescriptor.daemonInitialization(config);
      assertThat(TransportDescriptor.getNativeTransportMaxMessageSizeInBytes()).isEqualTo(2000);

      TransportDescriptor.setNativeTransportMaxConcurrentRequestsInBytes(1000);
      assertThat(TransportDescriptor.getNativeTransportMaxMessageSizeInBytes()).isEqualTo(1000);

      TransportDescriptor.setNativeTransportMaxConcurrentRequestsInBytesPerIp(500);
      assertThat(TransportDescriptor.getNativeTransportMaxMessageSizeInBytes()).isEqualTo(500);

      TransportDescriptor.setNativeTransportMaxConcurrentRequestsInBytesPerIp(4000);
      assertThat(TransportDescriptor.getNativeTransportMaxMessageSizeInBytes()).isEqualTo(1000);

      TransportDescriptor.setNativeTransportMaxConcurrentRequestsInBytes(4000);
      assertThat(TransportDescriptor.getNativeTransportMaxMessageSizeInBytes()).isEqualTo(2000);
    } finally {
      Config restore = new Config();
      restore.native_transport_max_concurrent_requests_in_bytes = globalLimit;
      restore.native_transport_max_concurrent_requests_in_bytes_per_ip = endpointLimit;
      TransportDescriptor.daemonInitialization(restore);
    }
  }
}
