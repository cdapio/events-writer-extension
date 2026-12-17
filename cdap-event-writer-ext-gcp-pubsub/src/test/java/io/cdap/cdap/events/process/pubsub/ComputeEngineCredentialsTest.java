/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.cdap.events.process.pubsub;

import com.sun.net.httpserver.HttpServer;
import org.junit.Assert;
import org.junit.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit tests for {@link ComputeEngineCredentials}.
 */
public class ComputeEngineCredentialsTest {

  @Test
  public void testSendsAuthHeadersAndRefreshesLazily() throws Exception {
    List<String> observedTokens = new CopyOnWriteArrayList<>();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/v3Internal/worker/token", exchange -> {
      String tokenHeader = exchange.getRequestHeaders().getFirst("X-CDAP-Worker-Client-Token");
      if (tokenHeader == null || !tokenHeader.startsWith("CDAP-Internal dispatch-")) {
        byte[] forbidden = "forbidden".getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(403, forbidden.length);
        try (OutputStream os = exchange.getResponseBody()) {
          os.write(forbidden);
        }
        return;
      }
      observedTokens.add(tokenHeader);
      byte[] body = ("{\"access_token\":\"sa-token-" + observedTokens.size()
          + "\",\"expires_in\":3600}").getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, body.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(body);
      }
    });
    server.start();
    try {
      String endpoint = "http://127.0.0.1:" + server.getAddress().getPort()
          + "/v3Internal/worker/token";
      AtomicInteger calls = new AtomicInteger();
      ComputeEngineCredentials credentials = ComputeEngineCredentials.getOrCreate(
          endpoint,
          () -> {
            int attempt = calls.incrementAndGet();
            if (attempt == 1) {
              return Collections.emptyMap();
            }
            return Collections.singletonMap(
                "X-CDAP-Worker-Client-Token", "CDAP-Internal dispatch-" + attempt);
          });

      Assert.assertEquals("sa-token-1", credentials.getAccessToken().getTokenValue());
      Assert.assertEquals(Collections.singletonList("CDAP-Internal dispatch-2"), observedTokens);

      Assert.assertEquals("sa-token-2", credentials.refreshAccessToken().getTokenValue());
      Assert.assertEquals(2, observedTokens.size());
      Assert.assertEquals("CDAP-Internal dispatch-3", observedTokens.get(1));
    } finally {
      server.stop(0);
    }
  }
}
