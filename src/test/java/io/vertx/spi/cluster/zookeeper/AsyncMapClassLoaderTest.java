/*
 *  Copyright (c) 2011-2026 The original author or authors
 *  ------------------------------------------------------
 *  All rights reserved. This program and the accompanying materials
 *  are made available under the terms of the Eclipse Public License v1.0
 *  and Apache License v2.0 which accompanies this distribution.
 *
 *       The Eclipse Public License is available at
 *       http://www.eclipse.org/legal/epl-v10.html
 *
 *       The Apache License v2.0 is available at
 *       http://www.opensource.org/licenses/apache2.0.php
 *
 *  You may elect to redistribute this code under either of these licenses.
 */

package io.vertx.spi.cluster.zookeeper;

import io.vertx.core.buffer.Buffer;
import io.vertx.core.shareddata.AsyncMap;
import io.vertx.core.spi.cluster.ClusterManager;
import io.vertx.test.core.VertxTestBase;
import org.junit.Test;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Values must be read when the caller thread has no context class loader, e.g. a ZooKeeper client thread.
 */
public class AsyncMapClassLoaderTest extends VertxTestBase {

  private final MockZKCluster zkCluster = new MockZKCluster();
  private AsyncMap<String, Buffer> map;

  @Override
  protected ClusterManager getClusterManager() {
    return zkCluster.getClusterManager();
  }

  @Override
  public void setUp() throws Exception {
    super.setUp();
    startNodes(1);
    map = vertices[0].sharedData().<String, Buffer>getAsyncMap("classloader").await();
  }

  @Override
  protected void tearDown() throws Exception {
    super.tearDown();
    zkCluster.stop();
  }

  @Test
  public void testGet() throws Exception {
    Buffer value = Buffer.buffer("value");
    map.put("key", value).await();
    assertEquals(value, withoutContextClassLoader(() -> map.get("key").await()));
  }

  @Test
  public void testRemove() throws Exception {
    Buffer value = Buffer.buffer("value");
    map.put("key", value).await();
    assertEquals(value, withoutContextClassLoader(() -> map.remove("key").await()));
    assertNull(map.get("key").await());
  }

  @Test
  public void testPutIfAbsent() throws Exception {
    Buffer value = Buffer.buffer("value");
    map.put("key", value).await();
    assertEquals(value, withoutContextClassLoader(() -> map.putIfAbsent("key", Buffer.buffer("other")).await()));
  }

  /**
   * Call from a thread that is not a Vert.x thread and has no context class loader, the context created for this
   * thread has none either.
   */
  private <T> T withoutContextClassLoader(Callable<T> callable) throws Exception {
    CompletableFuture<T> result = new CompletableFuture<>();
    Thread thread = new Thread(() -> {
      try {
        result.complete(callable.call());
      } catch (Throwable t) {
        result.completeExceptionally(t);
      }
    });
    thread.setContextClassLoader(null);
    thread.start();
    return result.get(20, TimeUnit.SECONDS);
  }
}
