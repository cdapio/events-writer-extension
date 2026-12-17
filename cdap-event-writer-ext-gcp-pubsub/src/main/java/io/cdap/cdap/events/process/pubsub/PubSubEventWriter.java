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

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutureCallback;
import com.google.api.core.ApiFutures;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.gson.Gson;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.TopicName;
import io.cdap.cdap.spi.events.EventWriter;
import io.cdap.cdap.spi.events.EventWriterContext;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.ProxiedSocketAddress;
import io.grpc.ProxyDetector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/**
 * {@link EventWriter} implementation for sending events to Pub/Sub
 */
public class PubSubEventWriter implements EventWriter {

  private static final Logger LOG = LoggerFactory.getLogger(PubSubEventWriter.class);
  private static final Gson GSON = new Gson();

  //Constant for retrieves the variables from the context
  private static final String CONFIG_PROJECT = "project";
  private static final String CONFIG_SA_PATH = "serviceAccountPath";
  private static final String CONFIG_TOKEN_ENDPOINT = "token.endpoint";
  private static final String CONFIG_TOPIC = "topic";
  private static final String CONFIG_PROXY_HOST = "proxyHost";
  private static final String CONFIG_PROXY_PORT = "proxyPort";

  private static final String CONFIG_WRITER_ID = "pub-sub-event-writer";
  private static final long DEFAULT_INIT_RETRY_COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(30);

  private final Object initLock = new Object();
  private final long initRetryCooldownNanos;
  @Nullable
  private final Executor externalInitExecutor;

  @Nullable
  private volatile Publisher publisher;
  @Nullable
  private volatile EventWriterContext eventWriterContext;
  private volatile boolean closed;
  private boolean initializing;
  private long lastInitFailureNanos;
  @Nullable
  private ExecutorService ownedInitExecutor;
  @Nullable
  private String serviceAccountPath;

  public PubSubEventWriter() {
    this(DEFAULT_INIT_RETRY_COOLDOWN_NANOS, null);
  }

  PubSubEventWriter(long initRetryCooldownNanos) {
    this(initRetryCooldownNanos, null);
  }

  PubSubEventWriter(long initRetryCooldownNanos, @Nullable Executor initExecutor) {
    this.initRetryCooldownNanos = initRetryCooldownNanos;
    this.externalInitExecutor = initExecutor;
  }

  @Override
  public void initialize(EventWriterContext eventWriterContext) {
    synchronized (initLock) {
      if (getPublisher() != null) {
        LOG.warn("Publisher is already initialized");
        return;
      }
      this.eventWriterContext = eventWriterContext;
      this.closed = false;
      this.lastInitFailureNanos = 0L;
    }
    EventWriterContext context = tryReserveInitContext();
    if (context != null) {
      runInitialization(context);
    }
  }

  @Nullable
  private EventWriterContext tryReserveInitContext() {
    if (getPublisher() != null || closed) {
      return null;
    }
    synchronized (initLock) {
      if (getPublisher() != null || closed || initializing) {
        return null;
      }
      if (lastInitFailureNanos != 0L
          && (System.nanoTime() - lastInitFailureNanos) < initRetryCooldownNanos) {
        return null;
      }
      EventWriterContext context = this.eventWriterContext;
      if (context == null) {
        return null;
      }
      this.initializing = true;
      return context;
    }
  }

  private void scheduleAsyncInitialize() {
    EventWriterContext context = tryReserveInitContext();
    if (context == null) {
      return;
    }
    Executor executor = getOrCreateInitExecutor();
    if (executor == null) {
      synchronized (initLock) {
        this.initializing = false;
      }
      return;
    }
    try {
      executor.execute(() -> runInitialization(context));
    } catch (RejectedExecutionException e) {
      synchronized (initLock) {
        this.initializing = false;
      }
      LOG.debug("Skipping async Pub/Sub publisher initialization because executor is shut down", e);
    }
  }

  @Nullable
  private Executor getOrCreateInitExecutor() {
    if (externalInitExecutor != null) {
      return externalInitExecutor;
    }
    synchronized (initLock) {
      if (closed) {
        return null;
      }
      if (ownedInitExecutor == null) {
        ownedInitExecutor = Executors.newSingleThreadExecutor(runnable -> {
          Thread thread = new Thread(runnable, "pubsub-event-writer-init");
          thread.setDaemon(true);
          return thread;
        });
      }
      return ownedInitExecutor;
    }
  }

  private void runInitialization(EventWriterContext context) {
    Publisher created = null;
    boolean shutdownCreated = false;
    try {
      created = createPublisher(context);
      LOG.info("Publisher created successfully");
    } catch (Exception e) {
      LOG.error("Error creating pubsub events.publisher.", e);
    } finally {
      synchronized (initLock) {
        this.initializing = false;
        if (created != null) {
          if (this.closed) {
            shutdownCreated = true;
          } else {
            this.publisher = created;
            this.lastInitFailureNanos = 0L;
          }
        } else {
          this.lastInitFailureNanos = System.nanoTime();
        }
      }
      if (shutdownCreated) {
        shutdownPublisher(created);
      }
    }
  }

  /**
   * Builds a {@link Publisher} from the given {@link EventWriterContext}.
   */
  protected Publisher createPublisher(EventWriterContext eventWriterContext) throws IOException {
    String projectId = eventWriterContext.getProperties().get(CONFIG_PROJECT);
    String topicId = eventWriterContext.getProperties().get(CONFIG_TOPIC);
    serviceAccountPath = eventWriterContext.getProperties().get(CONFIG_SA_PATH);
    String tokenEndPoint = eventWriterContext.getProperties().get(CONFIG_TOKEN_ENDPOINT);
    LOG.debug("Using token end point {}.", tokenEndPoint);

    TopicName topicName = TopicName.of(projectId, topicId);

    Publisher.Builder publisherBuilder = Publisher.newBuilder(topicName);
    publisherBuilder = setCredentials(
        publisherBuilder, tokenEndPoint, eventWriterContext::getTokenEndpointAuthHeaders);
    String proxyHost = eventWriterContext.getProperties().get(CONFIG_PROXY_HOST);
    String proxyPort = eventWriterContext.getProperties().get(CONFIG_PROXY_PORT);
    // This means to configure the proxy if it comes from the CDAP configuration
    if (proxyHost != null && proxyPort != null) {
      configureChannelProxy(publisherBuilder, proxyHost, proxyPort);
    }
    return publisherBuilder.build();
  }

  private Publisher.Builder setCredentials(
      Publisher.Builder publishBuilder, String tokenEndPoint,
      Supplier<Map<String, String>> tokenAuthHeadersSupplier) throws IOException {
    // Use SA if present
    if (this.serviceAccountPath != null) {
      LOG.debug("Using provided service account path for fetching credentials.");
      return publishBuilder
        .setCredentialsProvider(
          () -> GoogleCredentials.fromStream(getCredentials(serviceAccountPath)));
    }

    // Use token end point for token
    return publishBuilder.setCredentialsProvider(
        () -> ComputeEngineCredentials.getOrCreate(tokenEndPoint, tokenAuthHeadersSupplier));
  }

  /**
   * Method to use the service account path as a File
   *
   * @param serviceAccountPath Service account where is storage
   * @return Service account as a file
   * @throws FileNotFoundException If the file does not exists, it will throws a FileNotFoundException
   */
  private InputStream getCredentials(String serviceAccountPath) throws FileNotFoundException {
    File credentialsFile = new File(serviceAccountPath);
    return new FileInputStream(credentialsFile);
  }

  /**
   * Method to configure proxy to the Pub/Sub Builder
   *
   * @param builder   Pub/Sub builder where was already initialized with the topic name, and project
   * @param proxyHost Proxy host where configure the use of the proxy
   * @param proxyPort Proxy port where configure the use of the proxy
   * @throws NumberFormatException
   */
  private void configureChannelProxy(Publisher.Builder builder, String proxyHost, String proxyPort)
    throws NumberFormatException {
    SocketAddress proxySocketAddress = new InetSocketAddress(proxyHost, Integer.parseInt(proxyPort));
    builder.setChannelProvider(
      InstantiatingGrpcChannelProvider.newBuilder()
        .setChannelConfigurator(managedChannelBuilder -> managedChannelBuilder.proxyDetector(
          new ProxyDetector() {
            @Nullable
            @Override
            public ProxiedSocketAddress proxyFor(SocketAddress socketAddress) {
              if (socketAddress == null) {
                return null;
              }
              return HttpConnectProxiedSocketAddress.newBuilder()
                .setTargetAddress((InetSocketAddress) socketAddress)
                .setProxyAddress(proxySocketAddress)
                .build();
            }
          }))
        .build()
    );
  }

  /**
   * @return Instance Pub/sub publisher
   */
  protected Publisher getPublisher() {
    return this.publisher;
  }

  @Override
  public void write(Collection events) {
    Publisher activePublisher = getPublisher();
    if (activePublisher == null) {
      scheduleAsyncInitialize();
      LOG.warn("Publisher is not initialized, events will not be published.");
      return;
    }
    Iterator iterator = events.iterator();

    while (iterator.hasNext()) {
      String stringEvent = GSON.toJson(iterator.next());
      ByteString data = ByteString.copyFromUtf8(stringEvent);
      PubsubMessage pubsubMessage = PubsubMessage.newBuilder().setData(data).build();
      ApiFuture<String> future = activePublisher.publish(pubsubMessage);
      ApiFutures.addCallback(
        future,
        new ApiFutureCallback<String>() {

          @Override
          public void onFailure(Throwable e) {
            LOG.error("Error publishing message", e);
          }

          @Override
          public void onSuccess(String messageId) {
            LOG.trace("Published message ID: " + messageId);
          }
        },
        MoreExecutors.directExecutor());
    }
  }

  @Override
  public String getID() {
    return CONFIG_WRITER_ID;
  }

  @Override
  public void close() {
    this.closed = true;
    Publisher activePublisher;
    ExecutorService executorToShutdown;
    synchronized (initLock) {
      activePublisher = getPublisher();
      this.publisher = null;
      executorToShutdown = this.ownedInitExecutor;
      this.ownedInitExecutor = null;
    }
    if (executorToShutdown != null) {
      executorToShutdown.shutdownNow();
    }
    if (activePublisher == null) {
      return;
    }
    shutdownPublisher(activePublisher);
  }

  private void shutdownPublisher(Publisher publisherToShutdown) {
    publisherToShutdown.shutdown();
    try {
      publisherToShutdown.awaitTermination(15, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.error("Error while attempting to shutdown publisher", e);
    }
  }
}
