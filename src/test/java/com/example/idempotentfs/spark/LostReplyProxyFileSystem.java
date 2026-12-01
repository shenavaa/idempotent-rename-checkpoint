package com.example.idempotentfs.spark;

import java.net.URI;

import org.apache.hadoop.fs.FilterFileSystem;

/**
 * "lostreplyproxy:///": a FilterFileSystem that is NOT a LocalFileSystem, wrapping
 * LostReplyFileSystem. Checks that the manager finds the local file system through an arbitrary
 * wrapper. (Hive's ProxyLocalFileSystem, which a plain local path resolves to with the EMR on EKS
 * image jars, is a LocalFileSystem subclass and is covered by
 * inodeIsReadableForPlainLocalCheckpointPath.)
 */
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
