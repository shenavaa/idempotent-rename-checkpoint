// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import java.net.URI;

import org.apache.hadoop.fs.FilterFileSystem;

/** A filter that is not itself a LocalFileSystem; the manager must find the local delegate. */
public class LostReplyProxyFileSystem extends FilterFileSystem {
  public LostReplyProxyFileSystem() {
    super(new LostReplyFileSystem() {
      @Override
      public URI getUri() {
        return URI.create("lostreplyproxy:///");
      }

      @Override
      public String getScheme() {
        return "lostreplyproxy";
      }
    });
  }

  @Override
  public URI getUri() {
    return URI.create("lostreplyproxy:///");
  }

  @Override
  public String getScheme() {
    return "lostreplyproxy";
  }
}
