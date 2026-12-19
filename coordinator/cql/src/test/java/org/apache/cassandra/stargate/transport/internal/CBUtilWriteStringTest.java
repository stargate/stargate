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
import org.apache.cassandra.stargate.exceptions.InvalidRequestException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.messages.ErrorMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.junit.jupiter.api.Test;

public class CBUtilWriteStringTest {

  @Test
  public void testWriteStringRefusesOverMaxUnsignedShort() {
    ByteBuf buf = Unpooled.buffer();
    try {
      String tooLongAscii = "a".repeat(FBUtilities.MAX_UNSIGNED_SHORT + 1);
      assertThatThrownBy(() -> CBUtil.writeString(tooLongAscii, buf))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("String too large");

      // 32768 two-byte chars = 65536 UTF-8 bytes
      String tooLongUtf8 = "\u00e9".repeat(32768);
      assertThatThrownBy(() -> CBUtil.writeString(tooLongUtf8, buf))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("String too large");
    } finally {
      buf.release();
    }
  }

  @Test
  public void testWriteStringAcceptsMaxLengthAndSupplementaryUtf8() {
    ByteBuf buf = Unpooled.buffer();
    try {
      String exact = "a".repeat(FBUtilities.MAX_UNSIGNED_SHORT);
      CBUtil.writeString(exact, buf);
      assertThat(buf.readableBytes()).isEqualTo(CBUtil.sizeOfString(exact));
      assertThat(CBUtil.readString(buf)).isEqualTo(exact);

      // 4-byte UTF-8 code point (surrogate pair in UTF-16)
      String emoji = "\uD83D\uDE00".repeat(10);
      CBUtil.writeString(emoji, buf);
      assertThat(buf.readableBytes()).isEqualTo(CBUtil.sizeOfString(emoji));
      assertThat(CBUtil.readString(buf)).isEqualTo(emoji);
    } finally {
      buf.release();
    }
  }

  @Test
  public void testTruncateStringCutsAtCharacterBoundary() {
    assertThat(CBUtil.truncateString("abc", 3)).isEqualTo("abc");
    assertThat(CBUtil.truncateString("abcd", 3)).isEqualTo("abc");
    // 2-byte char: 5 bytes fits two chars (4 bytes)
    assertThat(CBUtil.truncateString("\u00e9\u00e9\u00e9", 5)).isEqualTo("\u00e9\u00e9");
    // 4-byte supplementary char: 7 bytes fits one char (4 bytes), never splits a surrogate pair
    String twoEmojis = "\uD83D\uDE00\uD83D\uDE00";
    assertThat(CBUtil.truncateString(twoEmojis, 7)).isEqualTo("\uD83D\uDE00");
  }

  @Test
  public void testErrorMessageTruncatesOverlongMessage() {
    String longMsg = "\u00e9".repeat(40000);
    ErrorMessage error = ErrorMessage.fromException(new InvalidRequestException(longMsg));
    error.setStreamId(1);
    Envelope encoded = error.encode(ProtocolVersion.V5);
    try {
      ErrorMessage decoded = ErrorMessage.codec.decode(encoded.body, ProtocolVersion.V5);
      String decodedMsg = decoded.error.getMessage();
      assertThat(CBUtil.encodedUTF8Length(decodedMsg))
          .isLessThanOrEqualTo(FBUtilities.MAX_UNSIGNED_SHORT);
      assertThat(longMsg).startsWith(decodedMsg);
      assertThat(decodedMsg.length()).isGreaterThan(30000);
    } finally {
      encoded.release();
    }
  }
}
