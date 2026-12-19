package io.stargate.db.cassandra.impl.interceptors;

import io.stargate.db.EventListener;
import java.nio.ByteBuffer;
import java.util.Map;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;

/**
 * An interface for intercepting queries and node lifecycle events. It's used to intercept
 * `system.local` and `system.peers` queries and topology events for stargate nodes.
 */
public interface QueryInterceptor {
  void initialize();

  ResultMessage interceptQuery(
      CQLStatement statement,
      QueryState state,
      QueryOptions options,
      Map<String, ByteBuffer> customPayload,
      Dispatcher.RequestTime requestTime);

  void register(EventListener listener);
}
