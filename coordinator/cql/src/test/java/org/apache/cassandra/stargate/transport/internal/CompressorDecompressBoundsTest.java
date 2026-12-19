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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.EnumSet;
import org.apache.cassandra.stargate.config.Config;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.xerial.snappy.Snappy;

public class CompressorDecompressBoundsTest {
  // Declared uncompressed length = 0x7FFFFFF0 (~2 GiB), big-endian.
  private static final int LARGE_UNCOMPRESSED_LENGTH = 0x7FFFFFF0;

  @BeforeAll
  public static void setUp() {
    CqlTestChannel.configure();
  }

  private static Envelope frameWithBody(ByteBuf body) {
    // decompress() never inspects header.type, so any type is fine.
    return Envelope.create(
        Message.Type.OPTIONS,
        0,
        ProtocolVersion.V4,
        EnumSet.noneOf(Envelope.Header.Flag.class),
        body);
  }

  @Test
  public void lz4DecompressRejectsOversizedDeclaredLength() {
    ByteBuf body = Unpooled.buffer(8);
    body.writeInt(LARGE_UNCOMPRESSED_LENGTH);
    body.writeBytes(new byte[] {0x10, 0x00, 0x00, 0x00}); // stand-in for a tiny LZ4 block
    Envelope frame = frameWithBody(body);
    assertThatThrownBy(() -> Compressor.LZ4Compressor.instance.decompress(frame))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("Invalid uncompressed frame length")
        .hasMessageContaining("native_transport_max_frame_size");
    assertThat(body.refCnt()).isZero();
  }

  @Test
  public void lz4DecompressRejectsNegativeDeclaredLength() {
    // 0x80000000 decodes to Integer.MIN_VALUE via the big-endian shift in decompress().
    ByteBuf body = Unpooled.buffer(8);
    body.writeInt(0x80000000);
    body.writeBytes(new byte[] {0x00, 0x00, 0x00, 0x00});
    Envelope frame = frameWithBody(body);
    assertThatThrownBy(() -> Compressor.LZ4Compressor.instance.decompress(frame))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("Invalid uncompressed frame length");
    assertThat(body.refCnt()).isZero();
  }

  @Test
  public void snappyDecompressRejectsOversizedDeclaredLength() throws Exception {
    Assumptions.assumeTrue(Compressor.SnappyCompressor.instance != null);
    int originalMb = TransportDescriptor.getNativeTransportMaxFrameSize() / (1024 * 1024);
    try {
      Config config = new Config();
      config.native_transport_max_frame_size_in_mb = 1;
      TransportDescriptor.daemonInitialization(config);
      byte[] raw = new byte[(1024 * 1024) + 16];
      byte[] compressed = Snappy.compress(raw);
      ByteBuf body = Unpooled.wrappedBuffer(compressed);
      Envelope frame = frameWithBody(body);
      assertThatThrownBy(() -> Compressor.SnappyCompressor.instance.decompress(frame))
          .isInstanceOf(ProtocolException.class)
          .hasMessageContaining("Invalid uncompressed frame length")
          .hasMessageContaining("native_transport_max_frame_size");
      assertThat(body.refCnt()).isZero();
    } finally {
      Config restore = new Config();
      restore.native_transport_max_frame_size_in_mb = originalMb;
      TransportDescriptor.daemonInitialization(restore);
    }
  }

  @Test
  public void lz4DecompressReleasesInputWhenTooShort() {
    ByteBuf body = Unpooled.buffer(2);
    body.writeShort(0);
    Envelope frame = frameWithBody(body);
    assertThatThrownBy(() -> Compressor.LZ4Compressor.instance.decompress(frame))
        .isInstanceOf(ProtocolException.class)
        .hasMessageContaining("LZ4 compressed");
    assertThat(body.refCnt()).isZero();
  }
}
