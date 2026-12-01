// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Enumeration;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

import org.apache.xbean.asm9.ClassReader;
import org.apache.xbean.asm9.ClassVisitor;
import org.apache.xbean.asm9.MethodVisitor;
import org.apache.xbean.asm9.Opcodes;

/**
 * Finds, in the Spark jars on the class path, every class that calls a given method. Used to notice
 * when a Spark version writes files in a place the checkpoint tests do not know about.
 */
final class SparkBytecodeScan {

  private SparkBytecodeScan() {
  }

  /** The jar (or class directory) a class was loaded from, or null if the class is not present. */
  static Path jarOf(String className) {
    try {
      Class<?> c = Class.forName(className, false, SparkBytecodeScan.class.getClassLoader());
      return Paths.get(c.getProtectionDomain().getCodeSource().getLocation().toURI());
    } catch (ClassNotFoundException | URISyntaxException | RuntimeException e) {
      return null;
    }
  }

  /**
   * Top-level class names (Scala closures and companions folded into their outer class) that call
   * {@code owner.name} in any Spark jar holding one of {@code anchorClasses}.
   *
   * @param owners internal names such as "org/apache/hadoop/fs/FileSystem"; a call counts when the
   *     method owner is one of them
   * @param methodNames names such as "rename"
   */
  static SortedSet<String> callers(String[] anchorClasses, String[] owners, String... methodNames)
      throws IOException {
    SortedSet<String> found = new TreeSet<>();
    SortedSet<Path> jars = new TreeSet<>();
    for (String anchor : anchorClasses) {
      Path jar = jarOf(anchor);
      if (jar != null) {
        jars.add(jar);
      }
    }
    for (Path jar : jars) {
      if (Files.isDirectory(jar)) {
        throw new IOException("class directories are not scanned: " + jar);
      }
      try (JarFile jf = new JarFile(jar.toFile())) {
        Enumeration<JarEntry> entries = jf.entries();
        while (entries.hasMoreElements()) {
          JarEntry e = entries.nextElement();
          if (!e.getName().endsWith(".class")) {
            continue;
          }
          try (InputStream in = jf.getInputStream(e)) {
            scan(new ClassReader(in), owners, methodNames, found);
          }
        }
      }
    }
    return found;
  }

  private static void scan(ClassReader reader, String[] owners, String[] methodNames,
      SortedSet<String> found) {
    final String className = topLevel(reader.getClassName());
    reader.accept(new ClassVisitor(Opcodes.ASM9) {
      @Override
      public MethodVisitor visitMethod(int access, String name, String descriptor, String signature,
          String[] exceptions) {
        return new MethodVisitor(Opcodes.ASM9) {
          @Override
          public void visitMethodInsn(int opcode, String owner, String callee, String desc,
              boolean isInterface) {
            if (matches(owner, owners) && matches(callee, methodNames)) {
              found.add(className);
            }
          }
        };
      }
    }, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
  }

  private static boolean matches(String value, String[] wanted) {
    for (String w : wanted) {
      if (w.equals(value)) {
        return true;
      }
    }
    return false;
  }

  /** "a/b/C$$anonfun$d$1" and "a/b/C$" both become "a.b.C". */
  static String topLevel(String internalName) {
    String n = internalName.replace('/', '.');
    int dollar = n.indexOf('$');
    return dollar < 0 ? n : n.substring(0, dollar);
  }
}
