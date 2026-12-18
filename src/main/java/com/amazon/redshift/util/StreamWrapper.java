/*
 * Copyright (c) 2004, PostgreSQL Global Development Group
 * See the LICENSE file in the project root for more information.
 */
// Copyright (c) 2004, Open Cloud Limited.

package com.amazon.redshift.util;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

import com.amazon.redshift.logger.LogLevel;
import com.amazon.redshift.logger.RedshiftLogger;

/**
 * Wrapper around a length-limited InputStream.
 *
 * @author Oliver Jowett (oliver@opencloud.com)
 */
public class StreamWrapper {

  // Visible for testing: streams of this many bytes or more are spooled to a temporary file.
  static final int MAX_MEMORY_BUFFER_BYTES = 51200;

  // Visible for testing.
  static final String TEMP_FILE_PREFIX = "redshift-rsjdbc-stream";

  // Spool file names carry 64 random bits, so a collision is practically impossible and the
  // retry is never expected to run. The bound only keeps a file system that keeps reporting
  // "already exists" from looping forever.
  static final int MAX_CREATE_ATTEMPTS = 100;

  // CREATE_NEW fails instead of opening an existing file or following a symlink.
  // DELETE_ON_CLOSE unlinks the file as soon as it is opened on POSIX systems, and on Windows
  // has the OS delete it when the handle is closed or the process exits.
  private static final Set<StandardOpenOption> SPOOL_FILE_OPTIONS = EnumSet.of(
      StandardOpenOption.CREATE_NEW, StandardOpenOption.READ, StandardOpenOption.WRITE,
      StandardOpenOption.DELETE_ON_CLOSE);

  private static final FileAttribute<Set<PosixFilePermission>> OWNER_ONLY =
      PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));

  private static final SecureRandom RANDOM = new SecureRandom();

  private static final AtomicBoolean NOSHARE_FALLBACK_LOGGED = new AtomicBoolean();

  public StreamWrapper(byte[] data, int offset, int length) {
    this.stream = null;
    this.rawData = data;
    this.offset = offset;
    this.length = length;
  }

  public StreamWrapper(InputStream stream, int length) {
    this.stream = stream;
    this.rawData = null;
    this.offset = 0;
    this.length = length;
  }

  public StreamWrapper(InputStream stream) throws RedshiftException {
    try {
      ByteArrayOutputStream memoryOutputStream = new ByteArrayOutputStream();
      final int memoryLength = copyStream(stream, memoryOutputStream, MAX_MEMORY_BUFFER_BYTES);
      byte[] rawData = memoryOutputStream.toByteArray();

      if (memoryLength == -1) {
        final FileChannel spoolFile = openSpoolFile();
        final int diskLength;
        try {
          OutputStream diskOutputStream = new SpoolOutputStream(spoolFile);
          diskOutputStream.write(rawData);
          diskLength = copyStream(stream, diskOutputStream, Integer.MAX_VALUE - rawData.length);
          if (diskLength == -1) {
            throw new RedshiftException(GT.tr("Object is too large to send over the protocol."),
                RedshiftState.NUMERIC_CONSTANT_OUT_OF_RANGE);
          }
          uninterruptibly(() -> spoolFile.position(0));
        } catch (Throwable t) {
          // Closing the channel releases the spooled copy of the parameter.
          try {
            spoolFile.close();
          } catch (IOException e) {
            t.addSuppressed(e);
          }
          throw t;
        }
        this.offset = 0;
        this.length = rawData.length + diskLength;
        this.rawData = null;
        this.stream = new SpoolInputStream(spoolFile, this.length);
      } else {
        this.rawData = rawData;
        this.stream = null;
        this.offset = 0;
        this.length = rawData.length;
      }
    } catch (IOException e) {
      throw new RedshiftException(GT.tr("An I/O error occurred while sending to the backend."),
          RedshiftState.IO_ERROR, e);
    }
  }

  public InputStream getStream() {
    if (stream != null) {
      return stream;
    }

    return new java.io.ByteArrayInputStream(rawData, offset, length);
  }

  public int getLength() {
    return length;
  }

  public int getOffset() {
    return offset;
  }

  public byte[] getBytes() {
    return rawData;
  }

  public String toString() {
    return "<stream of " + length + " bytes>";
  }

  /**
   * Creates and opens a new spool file in {@code java.io.tmpdir}. The file is created and
   * opened in one step and is never reopened by name. On POSIX systems it is readable and
   * writable only by its owner; on Windows no other open of it is allowed while it exists. So
   * another user cannot read it or substitute a file of their own.
   */
  private static FileChannel openSpoolFile() throws IOException {
    return openSpoolFile(Paths.get(System.getProperty("java.io.tmpdir")), RANDOM::nextLong);
  }

  // Visible for testing, so a test can force name collisions.
  static FileChannel openSpoolFile(Path tmpDir, LongSupplier nextName) throws IOException {
    boolean posix = tmpDir.getFileSystem().supportedFileAttributeViews().contains("posix");
    for (int attempt = 1; ; attempt++) {
      Path path = tmpDir.resolve(
          TEMP_FILE_PREFIX + Long.toUnsignedString(nextName.getAsLong()) + ".tmp");
      try {
        return posix ? openPosix(path) : openNonPosix(path, NoShareOptions.VALUE);
      } catch (FileAlreadyExistsException e) {
        if (attempt >= MAX_CREATE_ATTEMPTS) {
          throw e;
        }
      }
    }
  }

  private static FileChannel openPosix(Path path) throws IOException {
    FileChannel channel = FileChannel.open(path, SPOOL_FILE_OPTIONS, OWNER_ONLY);
    // The JDK unlinks a DELETE_ON_CLOSE file right after opening it, but ignores any error.
    // Try again so nothing is left on disk; this is a no-op once the file is gone.
    try {
      Files.deleteIfExists(path);
    } catch (IOException e) {
      // Best effort: the file is readable only by its owner either way.
    }
    return channel;
  }

  /**
   * Opens the spool file on a non-POSIX (Windows) file system. There its access comes from the
   * temp directory's ACL, and the JDK opens files with full sharing, so in a shared
   * java.io.tmpdir (for example C:\temp) another user could open it. The NOSHARE options deny
   * every other open for the file's whole life: it is created by this call (CREATE_NEW) and
   * deleted when this handle is closed (DELETE_ON_CLOSE). If they are unavailable or rejected,
   * falls back to the plain options, so a large parameter never fails because of them.
   */
  // Visible for testing.
  static FileChannel openNonPosix(Path path, Set<OpenOption> noShareOptions) throws IOException {
    if (noShareOptions != null) {
      try {
        return FileChannel.open(path, noShareOptions);
      } catch (FileAlreadyExistsException e) {
        throw e;
      } catch (IOException | UnsupportedOperationException e) {
        logNoShareFallback(e);
      }
    }
    return FileChannel.open(path, SPOOL_FILE_OPTIONS);
  }

  private static void logNoShareFallback(Exception e) {
    RedshiftLogger logger = RedshiftLogger.getDriverLogger();
    if (RedshiftLogger.isEnable() && logger != null
        && NOSHARE_FALLBACK_LOGGED.compareAndSet(false, true)) {
      logger.log(LogLevel.INFO, "Could not open stream spool files exclusively ({0}); "
          + "access to them follows the temp directory's permissions", e.toString());
    }
  }

  /** Resolved on first use, so the lookup only runs on non-POSIX file systems. */
  private static final class NoShareOptions {
    static final Set<OpenOption> VALUE = noShareSpoolFileOptions();
  }

  /**
   * The spool file options plus {@code com.sun.nio.file.ExtendedOpenOption} NOSHARE_READ,
   * NOSHARE_WRITE and NOSHARE_DELETE, or null if they are not all available. Loaded by
   * reflection because {@code com.sun.nio.file} is JDK-specific.
   */
  // Visible for testing.
  static Set<OpenOption> noShareSpoolFileOptions() {
    Set<OpenOption> options = new HashSet<OpenOption>(SPOOL_FILE_OPTIONS);
    try {
      Class<?> extendedOpenOption = Class.forName("com.sun.nio.file.ExtendedOpenOption");
      for (String name : new String[] {"NOSHARE_READ", "NOSHARE_WRITE", "NOSHARE_DELETE"}) {
        options.add((OpenOption) extendedOpenOption.getField(name).get(null));
      }
    } catch (ReflectiveOperationException | LinkageError | ClassCastException
        | SecurityException e) {
      return null;
    }
    return Collections.unmodifiableSet(options);
  }

  private interface ChannelOperation<T> {
    T run() throws IOException;
  }

  /**
   * Runs a channel operation with the thread's interrupt flag cleared, then restores the flag.
   * A FileChannel is closed by an interrupt, unlike the file streams it replaces, so a caller
   * with a pending interrupt would otherwise lose the spooled value.
   */
  private static <T> T uninterruptibly(ChannelOperation<T> operation) throws IOException {
    boolean interrupted = Thread.interrupted();
    try {
      return operation.run();
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Writes to the spool file. Not closed after spooling: that would close the channel. */
  private static final class SpoolOutputStream extends OutputStream {
    private final FileChannel channel;

    SpoolOutputStream(FileChannel channel) {
      this.channel = channel;
    }

    @Override
    public void write(int b) throws IOException {
      write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      final ByteBuffer buffer = ByteBuffer.wrap(b, off, len);
      uninterruptibly(() -> {
        while (buffer.hasRemaining()) {
          channel.write(buffer);
        }
        return null;
      });
    }
  }

  /**
   * Reads back a spooled stream parameter. The spool file has no name on POSIX systems and is
   * deleted by the OS when its handle is closed on Windows, so closing this stream releases it.
   */
  private static final class SpoolInputStream extends InputStream {
    /*
     * Usually, closing stream should be done by pgjdbc clients. Here it's an internally
     * managed stream so we need to auto-close it to release the spool file. Auto-closing will
     * be done when the first occurs: reaching EOF or Garbage Collection
     */
    private final FileChannel channel;
    private final int length;
    private boolean closed = false;
    private int position = 0;

    SpoolInputStream(FileChannel channel, int length) {
      this.channel = channel;
      this.length = length;
    }

    /**
     * Check if we should auto-close this stream
     */
    private void checkShouldClose(int readResult) throws IOException {
      if (readResult == -1) {
        close();
      } else {
        position += readResult;
        if (position >= length) {
          close();
        }
      }
    }

    @Override
    public int read() throws IOException {
      if (closed) {
        return -1;
      }
      byte[] b = new byte[1];
      int count = readChannel(b, 0, 1);
      checkShouldClose(count);
      return count == -1 ? -1 : b[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      if (closed) {
        return -1;
      }
      int result = readChannel(b, off, len);
      checkShouldClose(result);
      return result;
    }

    private int readChannel(byte[] b, int off, int len) throws IOException {
      final ByteBuffer buffer = ByteBuffer.wrap(b, off, len);
      return uninterruptibly(() -> channel.read(buffer));
    }

    @Override
    public void close() throws IOException {
      if (!closed) {
        closed = true;
        channel.close();
      }
    }

    // Suppress deprecation warning: finalize() is deprecated in Java 9+ but needed
    // for Java 8 compatibility and reliable resource cleanup in this specific case
    @SuppressWarnings("deprecation")
    @Override
    protected void finalize() throws IOException {
      // release the spool file if the stream was never fully read
      close();
    }
  }

  private static int copyStream(InputStream inputStream, OutputStream outputStream, int limit)
      throws IOException {
    int totalLength = 0;
    byte[] buffer = new byte[2048];
    int readLength = inputStream.read(buffer);
    while (readLength > 0) {
      totalLength += readLength;
      outputStream.write(buffer, 0, readLength);
      if (totalLength >= limit) {
        return -1;
      }
      readLength = inputStream.read(buffer);
    }
    return totalLength;
  }

  private final InputStream stream;
  private final byte[] rawData;
  private final int offset;
  private final int length;
}
