/*
 * Copyright © 2022 Cask Data, Inc.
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

import com.google.api.core.ApiFutures;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.gson.Gson;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;
import com.sun.net.httpserver.HttpServer;
import io.cdap.cdap.spi.events.Event;
import io.cdap.cdap.spi.events.EventType;
import io.cdap.cdap.spi.events.EventWriterContext;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

/**
 * Tests for the {@link PubSubEventWriter}.
 */
@RunWith(MockitoJUnitRunner.class)
public class PubSubEventWriterTest {
  private static final String PROJECT = "project";
  private static final String SA_PATH = "serviceAccountPath";
  private static final String TOPIC = "topic";
  private static final String PROXY_HOST = "proxyHost";
  private static final String PROXY_PORT = "proxyPort";
  private static final String WRITER_NAME = "pub-sub-event-writer";
  private static final Gson gson = new Gson();
  private static Map<String, String> mockedProperties;

  @BeforeClass
  public static void initTest() {
    mockedProperties = new HashMap<>();
    mockedProperties.put(PROJECT, "testproject");
    mockedProperties.put(SA_PATH, "test");
    mockedProperties.put(TOPIC, "test-topic");
    mockedProperties.put(PROXY_HOST, "0.0.0.0");
    mockedProperties.put(PROXY_PORT, "8080");
    mockedProperties.put(WRITER_NAME, "test-writer");
  }

  @Test
  public void testPublishEvent() {
    Event mockedEvent = new Event() {
      @Override
      public EventType getType() {
        return EventType.PROGRAM_STATUS;
      }

      @Override
      public long getPublishTime() {
        return 1;
      }

      @Override
      public String getVersion() {
        return "1.0.0";
      }

      @Override
      public String getInstanceName() {
        return "test-instance";
      }

      @Override
      public Object getEventDetails() {
        return "this-is-a-test";
      }
    };

    PubSubEventWriter original = new PubSubEventWriter();
    PubSubEventWriter eventWriter = Mockito.spy(original);
    Publisher mockedPublisher = Mockito.mock(Publisher.class);
    when(mockedPublisher.publish(any())).thenReturn(ApiFutures.immediateFuture("soy-el-message-id"));
    Mockito.doReturn(mockedPublisher).when(eventWriter).getPublisher();
    EventWriterContext mockContext = () -> mockedProperties;

    eventWriter.initialize(mockContext);

    String stringEvent = gson.toJson(mockedEvent);
    ByteString data = ByteString.copyFromUtf8(stringEvent);
    PubsubMessage pubsubMessage = PubsubMessage.newBuilder().setData(data).build();

    Collection<Event> events = new ArrayList<>();
    events.add(mockedEvent);
    eventWriter.write(events);
    Mockito.verify(mockedPublisher).publish(pubsubMessage);
  }

  @Test
  public void testPublishEventKo() {
    Event mockedEvent = new Event() {
      @Override
      public EventType getType() {
        return EventType.PROGRAM_STATUS;
      }

      @Override
      public long getPublishTime() {
        return 1;
      }

      @Override
      public String getVersion() {
        return "1.0.0";
      }

      @Override
      public String getInstanceName() {
        return "test-instance";
      }

      @Override
      public Object getEventDetails() {
        return "this-is-a-test";
      }
    };

    PubSubEventWriter original = new PubSubEventWriter();
    PubSubEventWriter eventWriter = Mockito.spy(original);
    Publisher mockedPublisher = Mockito.mock(Publisher.class);
    when(mockedPublisher.publish(any()))
      .thenReturn(ApiFutures.immediateFailedFuture(new Exception("Error publishing")));
    Mockito.doReturn(mockedPublisher).when(eventWriter).getPublisher();
    EventWriterContext mockContext = () -> mockedProperties;

    eventWriter.initialize(mockContext);

    String stringEvent = gson.toJson(mockedEvent);
    ByteString data = ByteString.copyFromUtf8(stringEvent);
    PubsubMessage pubsubMessage = PubsubMessage.newBuilder().setData(data).build();

    Collection<Event> events = new ArrayList<>();
    events.add(mockedEvent);
    eventWriter.write(events);
    Mockito.verify(mockedPublisher).publish(pubsubMessage);
  }

  @Test
  public void testClose() throws InterruptedException {
    PubSubEventWriter original = new PubSubEventWriter();
    PubSubEventWriter eventWriter = Mockito.spy(original);
    Publisher mockedPublisher = Mockito.mock(Publisher.class);

    Mockito.doReturn(mockedPublisher).when(eventWriter).getPublisher();
    Mockito.doNothing().when(mockedPublisher).shutdown();
    try {
      Mockito.doReturn(true).when(mockedPublisher).awaitTermination(15, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      e.printStackTrace();
    }
    EventWriterContext mockContext = () -> mockedProperties;

    eventWriter.initialize(mockContext);

    eventWriter.close();
    Mockito.verify(mockedPublisher).awaitTermination(15, TimeUnit.SECONDS);
  }

  @Test
  public void testInitializeForwardsTokenEndpointAuthHeaders() throws Exception {
    List<String> observedTokens = new CopyOnWriteArrayList<>();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/v3Internal/worker/token", exchange -> {
      String tokenHeader = exchange.getRequestHeaders().getFirst("X-CDAP-Worker-Client-Token");
      if (!"CDAP-Internal events-dispatch-token".equals(tokenHeader)) {
        byte[] forbidden = "forbidden".getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(403, forbidden.length);
        try (OutputStream os = exchange.getResponseBody()) {
          os.write(forbidden);
        }
        return;
      }
      observedTokens.add(tokenHeader);
      byte[] body = "{\"access_token\":\"events-sa-token\",\"expires_in\":3600}"
          .getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, body.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(body);
      }
    });
    server.start();
    PubSubEventWriter eventWriter = new PubSubEventWriter();
    try {
      String endpoint = "http://127.0.0.1:" + server.getAddress().getPort()
          + "/v3Internal/worker/token";
      Map<String, String> properties = new HashMap<>();
      properties.put(PROJECT, "testproject");
      properties.put(TOPIC, "test-topic");
      properties.put("token.endpoint", endpoint);
      EventWriterContext context = new EventWriterContext() {
        @Override
        public Map<String, String> getProperties() {
          return properties;
        }

        @Override
        public Map<String, String> getTokenEndpointAuthHeaders() {
          return Collections.singletonMap(
              "X-CDAP-Worker-Client-Token", "CDAP-Internal events-dispatch-token");
        }
      };

      eventWriter.initialize(context);
      Assert.assertNotNull(eventWriter.getPublisher());
      Assert.assertEquals(
          Collections.singletonList("CDAP-Internal events-dispatch-token"), observedTokens);
    } finally {
      eventWriter.close();
      server.stop(0);
    }
  }

  @Test
  public void testWriteRetriesInitializationAfterStartupFailure() throws Exception {
    Publisher mockedPublisher = Mockito.mock(Publisher.class);
    when(mockedPublisher.publish(any())).thenReturn(ApiFutures.immediateFuture("msg-1"));
    AtomicInteger attempts = new AtomicInteger();
    CountDownLatch asyncInitDone = new CountDownLatch(1);

    PubSubEventWriter eventWriter = new PubSubEventWriter(0L) {
      @Override
      protected Publisher createPublisher(EventWriterContext context) throws IOException {
        if (attempts.incrementAndGet() == 1) {
          throw new IOException("Task worker not reachable during startup");
        }
        asyncInitDone.countDown();
        return mockedPublisher;
      }
    };

    try {
      EventWriterContext context = () -> mockedProperties;
      eventWriter.initialize(context);
      Assert.assertNull(eventWriter.getPublisher());
      Assert.assertEquals(1, attempts.get());

      Event mockedEvent = createTestEvent("retry-init-test");

      // First write() schedules async initialization off the caller thread without blocking
      eventWriter.write(Collections.singletonList(mockedEvent));
      Assert.assertTrue(asyncInitDone.await(5, TimeUnit.SECONDS));

      // Wait briefly for the publisher reference to be published after createPublisher returns
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (eventWriter.getPublisher() == null && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      Assert.assertSame(mockedPublisher, eventWriter.getPublisher());
      Assert.assertEquals(2, attempts.get());

      // Subsequent write() publishes with the initialized publisher
      eventWriter.write(Collections.singletonList(mockedEvent));
      Mockito.verify(mockedPublisher).publish(any());

      // After close(), write() must not re-initialize the publisher.
      eventWriter.close();
      eventWriter.write(Collections.singletonList(mockedEvent));
      Assert.assertNull(eventWriter.getPublisher());
      Assert.assertEquals(2, attempts.get());
    } finally {
      eventWriter.close();
    }
  }

  @Test
  public void testWriteRespectsRetryCooldown() {
    AtomicInteger attempts = new AtomicInteger();
    PubSubEventWriter eventWriter =
        new PubSubEventWriter(TimeUnit.MINUTES.toNanos(1), Runnable::run) {
          @Override
          protected Publisher createPublisher(EventWriterContext context) throws IOException {
            attempts.incrementAndGet();
            throw new IOException("Task worker unavailable");
          }
        };

    eventWriter.initialize(() -> mockedProperties);
    Assert.assertEquals(1, attempts.get());

    eventWriter.write(Collections.singletonList(createTestEvent("cooldown-1")));
    eventWriter.write(Collections.singletonList(createTestEvent("cooldown-2")));
    Assert.assertEquals(1, attempts.get());
    Assert.assertNull(eventWriter.getPublisher());
  }

  @Test
  public void testWriteHandlesRuntimeExceptionDuringInit() {
    AtomicInteger attempts = new AtomicInteger();
    PubSubEventWriter eventWriter = new PubSubEventWriter(0L, Runnable::run) {
      @Override
      protected Publisher createPublisher(EventWriterContext context) {
        attempts.incrementAndGet();
        throw new IllegalArgumentException("Invalid topic configuration");
      }
    };

    eventWriter.initialize(() -> mockedProperties);
    eventWriter.write(Collections.singletonList(createTestEvent("runtime-ex")));
    Assert.assertEquals(2, attempts.get());
    Assert.assertNull(eventWriter.getPublisher());
  }

  @Test
  public void testErrorDuringInitResetsInitializingFlag() {
    Publisher mockedPublisher = Mockito.mock(Publisher.class);
    AtomicInteger attempts = new AtomicInteger();
    PubSubEventWriter eventWriter = new PubSubEventWriter(0L, Runnable::run) {
      @Override
      protected Publisher createPublisher(EventWriterContext context) {
        if (attempts.incrementAndGet() == 1) {
          throw new AssertionError("Simulated Error during init");
        }
        return mockedPublisher;
      }
    };

    try {
      eventWriter.initialize(() -> mockedProperties);
      Assert.fail("Expected AssertionError to propagate from initialize()");
    } catch (AssertionError expected) {
      // expected
    }
    Assert.assertNull(eventWriter.getPublisher());

    // initializing flag must have been reset in finally so a subsequent retry succeeds
    eventWriter.write(Collections.singletonList(createTestEvent("after-error")));
    Assert.assertSame(mockedPublisher, eventWriter.getPublisher());
    Assert.assertEquals(2, attempts.get());
  }

  @Test
  public void testCloseDuringConcurrentInitShutsDownCreatedPublisher() throws Exception {
    Publisher mockedPublisher = Mockito.mock(Publisher.class);
    CountDownLatch initStarted = new CountDownLatch(1);
    CountDownLatch allowInitFinish = new CountDownLatch(1);

    PubSubEventWriter eventWriter = new PubSubEventWriter(0L) {
      @Override
      protected Publisher createPublisher(EventWriterContext context) {
        initStarted.countDown();
        try {
          allowInitFinish.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return mockedPublisher;
      }
    };

    Thread initThread = new Thread(() -> eventWriter.initialize(() -> mockedProperties));
    initThread.start();
    Assert.assertTrue(initStarted.await(5, TimeUnit.SECONDS));

    // close() must return immediately without blocking on createPublisher()
    eventWriter.close();
    allowInitFinish.countDown();
    initThread.join(5000);

    Assert.assertNull(eventWriter.getPublisher());
    Mockito.verify(mockedPublisher).shutdown();
  }

  private static Event createTestEvent(String details) {
    return new Event() {
      @Override
      public EventType getType() {
        return EventType.PROGRAM_STATUS;
      }

      @Override
      public long getPublishTime() {
        return 1;
      }

      @Override
      public String getVersion() {
        return "1.0.0";
      }

      @Override
      public String getInstanceName() {
        return "test-instance";
      }

      @Override
      public Object getEventDetails() {
        return details;
      }
    };
  }
}
