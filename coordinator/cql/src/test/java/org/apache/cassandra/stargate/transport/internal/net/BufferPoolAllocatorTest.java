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

package org.apache.cassandra.stargate.transport.internal.net;

import static org.assertj.core.api.Assertions.assertThat;

import io.netty.buffer.ByteBuf;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import org.apache.cassandra.utils.memory.BufferPool;
import org.junit.jupiter.api.Test;

public class BufferPoolAllocatorTest {

  @Test
  public void testReleaseAfterResizeToOverflow() {
    int size = BufferPool.NORMAL_CHUNK_SIZE + 1;
    // the first allocation initialises Netty, which keeps some direct memory
    GlobalBufferPoolAllocator.instance.buffer(256, size).release();
    long usedBefore = GlobalBufferPoolAllocator.instance.usedSizeInBytes();
    long directMemoryUsed = directMemoryUsed();

    ByteBuf buffer = GlobalBufferPoolAllocator.instance.buffer(256, size);
    buffer.writeInt(42);
    buffer.capacity(size);
    assertThat(GlobalBufferPoolAllocator.instance.usedSizeInBytes()).isEqualTo(usedBefore + size);
    assertThat(buffer.readInt()).isEqualTo(42);
    buffer.release();

    assertThat(GlobalBufferPoolAllocator.instance.usedSizeInBytes()).isEqualTo(usedBefore);
    assertThat(directMemoryUsed()).isEqualTo(directMemoryUsed);
  }

  @Test
  public void testAdoptAfterResizeToOverflow() {
    int size = BufferPool.NORMAL_CHUNK_SIZE + 1;
    GlobalBufferPoolAllocator.instance.buffer(256, size).release();
    long usedBefore = GlobalBufferPoolAllocator.instance.usedSizeInBytes();
    long directMemoryUsed = directMemoryUsed();

    BufferPoolAllocator.Wrapped buffer =
        (BufferPoolAllocator.Wrapped) GlobalBufferPoolAllocator.instance.buffer(256, size);
    buffer.writeInt(42);
    buffer.capacity(size);
    ByteBuffer adopted = buffer.adopt();
    buffer.release();

    assertThat(GlobalBufferPoolAllocator.instance.usedSizeInBytes()).isEqualTo(usedBefore + size);
    assertThat(adopted.getInt()).isEqualTo(42);
    GlobalBufferPoolAllocator.instance.put(adopted);
    assertThat(GlobalBufferPoolAllocator.instance.usedSizeInBytes()).isEqualTo(usedBefore);
    assertThat(directMemoryUsed()).isEqualTo(directMemoryUsed);
  }

  private static long directMemoryUsed() {
    for (BufferPoolMXBean pool : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class))
      if (pool.getName().equals("direct")) return pool.getMemoryUsed();

    throw new AssertionError("The JVM reports no direct buffer pool");
  }
}
