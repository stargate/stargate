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

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.stargate.db.Authenticator;
import io.stargate.db.DriverInfo;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.cassandra.stargate.exceptions.ConfigurationException;
import org.apache.cassandra.stargate.transport.ProtocolException;
import org.apache.cassandra.stargate.transport.ProtocolVersion;
import org.apache.cassandra.stargate.transport.internal.CBUtil;
import org.apache.cassandra.stargate.transport.internal.Compressor;
import org.apache.cassandra.stargate.transport.internal.Envelope;
import org.apache.cassandra.stargate.transport.internal.Message;
import org.apache.cassandra.stargate.transport.internal.ServerConnection;
import org.apache.cassandra.stargate.transport.internal.TransportDescriptor;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.commons.lang3.StringEscapeUtils;
import org.apache.commons.lang3.StringUtils;

/** The initial message of the protocol. Sets up a number of connection options. */
public class StartupMessage extends Message.Request {
  public static final String CQL_VERSION = "CQL_VERSION";
  public static final String COMPRESSION = "COMPRESSION";
  public static final String PROTOCOL_VERSIONS = "PROTOCOL_VERSIONS";
  public static final String DRIVER_NAME = "DRIVER_NAME";
  public static final String DRIVER_VERSION = "DRIVER_VERSION";
  public static final String THROW_ON_OVERLOAD = "THROW_ON_OVERLOAD";

  public static final String STARTUP_CLIENT_OPTION_MAX_COUNT_PROP =
      "cassandra.startup_client_option.max_count";
  public static final String STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH_PROP =
      "cassandra.startup_client_option.key_max_length";
  public static final String STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH_PROP =
      "cassandra.startup_client_option.value_max_length";

  static final int DEFAULT_MAX_COUNT = 64;
  static final int DEFAULT_KEY_MAX_LENGTH = 256;
  static final int DEFAULT_VALUE_MAX_LENGTH = 1024;

  public static final Message.Codec<StartupMessage> codec =
      new Message.Codec<StartupMessage>() {
        @Override
        public StartupMessage decode(ByteBuf body, ProtocolVersion version) {
          Map<String, String> wireOptions = CBUtil.readStringMap(body);
          return new StartupMessage(upperCaseKeys(wireOptions), wireOptions);
        }

        @Override
        public void encode(StartupMessage msg, ByteBuf dest, ProtocolVersion version) {
          CBUtil.writeStringMap(msg.options, dest);
        }

        @Override
        public int encodedSize(StartupMessage msg, ProtocolVersion version) {
          return CBUtil.sizeOfStringMap(msg.options);
        }
      };

  /** The options with their keys upper-cased, which is how the server looks them up. */
  public final Map<String, String> options;

  /**
   * The options as received on the wire. Validation runs on these rather than on {@link #options}
   * so that the limits apply to what the client sent: upper-casing changes the UTF-8 length of some
   * keys and merges keys that differ only in case.
   */
  @VisibleForTesting final Map<String, String> wireOptions;

  public StartupMessage(Map<String, String> options) {
    this(options, options);
  }

  private StartupMessage(Map<String, String> options, Map<String, String> wireOptions) {
    super(Message.Type.STARTUP);
    this.options = options;
    this.wireOptions = wireOptions;
  }

  @Override
  protected CompletableFuture<? extends Response> execute(long queryStartNanoTime) {
    if (getCustomPayload() != null)
      throw new ProtocolException("STARTUP message cannot carry a custom payload");

    validateOptions(wireOptions);

    String cqlVersion = options.get(CQL_VERSION);
    if (cqlVersion == null)
      throw new ProtocolException("Missing value CQL_VERSION in STARTUP message");

    try {
      if (new CassandraVersion(cqlVersion).compareTo(new CassandraVersion("2.99.0")) < 0)
        throw new ProtocolException(
            String.format(
                "CQL version %s is not supported by the binary protocol (supported version are >= 3.0.0)",
                cqlVersion));
    } catch (IllegalArgumentException e) {
      throw new ProtocolException(e.getMessage());
    }

    if (options.containsKey(COMPRESSION)) {
      String compression = options.get(COMPRESSION).toLowerCase();
      if (compression.equals("snappy")) {
        if (Compressor.SnappyCompressor.instance == null)
          throw new ProtocolException("This instance does not support Snappy compression");

        if (getSource().header.version.isGreaterOrEqualTo(ProtocolVersion.V5))
          throw new ProtocolException("Snappy compression is not supported in protocol V5");

        connection.setCompressor(Compressor.SnappyCompressor.instance);
      } else if (compression.equals("lz4")) {
        connection.setCompressor(Compressor.LZ4Compressor.instance);
      } else {
        throw new ProtocolException(
            String.format("Unknown compression algorithm: %s", compression));
      }
    }

    connection.setThrowOnOverload("1".equals(options.get(THROW_ON_OVERLOAD)));

    String driverName = options.get(DRIVER_NAME);
    if (null != driverName) {
      ((ServerConnection) connection)
          .setPendingDriverInfo(DriverInfo.of(driverName, options.get(DRIVER_VERSION)));
    }

    Authenticator authenticator = persistence().getAuthenticator();
    if (authenticator.requireAuthentication())
      return CompletableFuture.completedFuture(
          new AuthenticateMessage(authenticator.getInternalClassName()));
    else return CompletableFuture.completedFuture(new ReadyMessage());
  }

  private static Map<String, String> upperCaseKeys(Map<String, String> options) {
    Map<String, String> newMap = new HashMap<String, String>(options.size());
    for (Map.Entry<String, String> entry : options.entrySet())
      newMap.put(entry.getKey().toUpperCase(), entry.getValue());
    return newMap;
  }

  public static void validateClientOptionLimits() {
    readIntProperty(STARTUP_CLIENT_OPTION_MAX_COUNT_PROP, DEFAULT_MAX_COUNT);
    readIntProperty(STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH_PROP, DEFAULT_KEY_MAX_LENGTH);
    readIntProperty(STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH_PROP, DEFAULT_VALUE_MAX_LENGTH);
  }

  private static int readIntProperty(String key, int defaultValue) {
    String val = System.getProperty(key);
    if (val == null) return defaultValue;
    try {
      return Integer.parseInt(val);
    } catch (NumberFormatException e) {
      throw new ConfigurationException(
          String.format("%s: invalid integer value '%s'", key, val), false);
    }
  }

  private static void validateString(String str, boolean isKey, int maxLength) {
    if (str == null) {
      if (isKey) throw new ProtocolException("Startup option keys cannot be null");
      return;
    }

    int utf8Length = 0;
    for (int i = 0; i < str.length(); ) {
      int cp = str.codePointAt(i);

      if (cp == '\n' || cp == '\r')
        throw new ProtocolException(
            String.format(
                "Startup option %s contains a newline character at index %d",
                isKey ? "key" : "value", i));

      int type = Character.getType(cp);
      if ((Character.isISOControl(cp) && cp != '\t')
          || type == Character.SURROGATE
          || type == Character.FORMAT
          || type == Character.LINE_SEPARATOR
          || type == Character.PARAGRAPH_SEPARATOR) {
        throw new ProtocolException(
            String.format(
                "Startup option %s contains a forbidden control or formatting character at index %d",
                isKey ? "key" : "value", i));
      }

      utf8Length += utf8ByteCount(cp);
      i += Character.charCount(cp);
    }

    // a negative limit means unlimited
    if (maxLength < 0 || utf8Length <= maxLength) return;

    String target =
        isKey
            ? String.format(
                "key '%s'", StringEscapeUtils.escapeJava(StringUtils.abbreviate(str, 23)))
            : "value";

    throw new ProtocolException(
        String.format(
            "Startup option %s exceeds maximum byte length: %d (maximum allowed is %d)",
            target, utf8Length, maxLength));
  }

  private static int utf8ByteCount(int codePoint) {
    if (codePoint < 0x80) return 1;
    if (codePoint < 0x800) return 2;
    if (codePoint < 0x10000) return 3;
    return 4;
  }

  @VisibleForTesting
  static void validateOptions(Map<String, String> options) {
    if (options == null || options.isEmpty()) return;

    int maxCount = readIntProperty(STARTUP_CLIENT_OPTION_MAX_COUNT_PROP, DEFAULT_MAX_COUNT);
    int maxKeyLength =
        readIntProperty(STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH_PROP, DEFAULT_KEY_MAX_LENGTH);
    int maxValueLength =
        readIntProperty(STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH_PROP, DEFAULT_VALUE_MAX_LENGTH);

    if (maxCount >= 0 && options.size() > maxCount)
      throw new ProtocolException(
          String.format(
              "Too many startup options provided: %d (maximum allowed is %d)",
              options.size(), maxCount));

    for (Map.Entry<String, String> entry : options.entrySet()) {
      validateString(entry.getKey(), true, maxKeyLength);
      validateString(entry.getValue(), false, maxValueLength);
    }
  }

  /**
   * Calculates the maximum encoded size of a STARTUP envelope based on the configured client option
   * limits, capped at {@link TransportDescriptor#getNativeTransportMaxFrameSize()}.
   */
  public static long maxEncodedSize() {
    int count = readIntProperty(STARTUP_CLIENT_OPTION_MAX_COUNT_PROP, DEFAULT_MAX_COUNT);
    int key = readIntProperty(STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH_PROP, DEFAULT_KEY_MAX_LENGTH);
    int value =
        readIntProperty(STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH_PROP, DEFAULT_VALUE_MAX_LENGTH);

    long frameLimit = TransportDescriptor.getNativeTransportMaxFrameSize();

    if (count < 0 || key < 0 || value < 0) return frameLimit;

    long perOption = 2L + key + 2L + value;
    long remaining = frameLimit - Envelope.Header.LENGTH - 2L;
    if (remaining <= 0 || count > remaining / perOption) return frameLimit;

    return Envelope.Header.LENGTH + 2L + (long) count * perOption;
  }

  @Override
  public String toString() {
    return "STARTUP " + options;
  }
}
