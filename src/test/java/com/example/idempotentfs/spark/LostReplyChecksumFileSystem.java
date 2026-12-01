// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import java.io.IOException;
import java.net.URI;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;

/**
 * "lostreplycrc:///": the checksum-writing LocalFileSystem (what a plain file:// checkpoint path
 * uses) layered over LostReplyFileSystem, so both the data file and its .crc rename lose replies.
 */
public class LostReplyChecksumFileSystem extends LocalFileSystem {
  public LostReplyChecksumFileSystem() {
    super(new LostReplyFileSystem() {
      @Override
      public URI getUri() {
        return URI.create("lostreplycrc:///");
      }

      @Override
      public String getScheme() {
        return "lostreplycrc";
      }
    });
  }

  @Override
  public URI getUri() {
    return URI.create("lostreplycrc:///");
  }

  @Override
  public String getScheme() {
    return "lostreplycrc";
  }

  // LocalFileSystem copies with "this" at both ends, which only works when its scheme is file://.
  // Under another scheme RocksDB's upload of a local file:/...sst is rejected ("Wrong FS"), so copy
  // to and from the real local file system, as ChecksumFileSystem does.
  @Override
  public void copyFromLocalFile(boolean delSrc, Path src, Path dst) throws IOException {
    FileUtil.copy(FileSystem.getLocal(getConf()), src, this, dst, delSrc, getConf());
  }

  @Override
  public void copyToLocalFile(boolean delSrc, Path src, Path dst) throws IOException {
    FileUtil.copy(this, src, FileSystem.getLocal(getConf()), dst, delSrc, getConf());
  }
}
