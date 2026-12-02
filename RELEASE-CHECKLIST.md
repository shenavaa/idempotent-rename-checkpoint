<!-- SPDX-License-Identifier: MIT-0 -->

# Release provenance checklist

The original work in this revision is licensed under [MIT-0](LICENSE). This checklist is for
maintainers preparing a release; it does not add conditions to the license or change the terms
of any third-party material.

## What the tests and jar use

The JUnit contract tests exercise the published [Spark 3.5.1 checkpoint interface](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/CheckpointFileManager.scala).
They observe final paths and bytes; they do not incorporate the earlier test port. Spark's
[public Scala suite](https://github.com/apache/spark/blob/v3.5.1/sql/core/src/test/scala/org/apache/spark/sql/execution/streaming/CheckpointFileManagerSuite.scala)
carries an Apache-2.0 header. That header does not establish rights to downstream changes or to
this project. The write-site guard checks class and method names in the installed Spark jars.

`pom.xml` builds a thin jar: Spark (including its Hadoop dependencies) is runtime-provided, and
JUnit is test-only. The [Spark LICENSE](https://github.com/apache/spark/blob/v3.5.1/LICENSE) and
[NOTICE](https://github.com/apache/spark/blob/v3.5.1/NOTICE) describe that upstream distribution,
not the contents or terms of this project.

The separate `-pilot.jar` is a test tool, not part of the runtime jar. Review it and its launcher
separately if they are proposed for distribution. Do not ship run directories, logs or checkpoints.

## Before publishing a release

- [ ] Confirm the provenance of new contributions. Mark project-owned files with
  `SPDX-License-Identifier: MIT-0`; do not replace third-party notices.
- [ ] Check the exact Maven version on `main` and review **both** the runtime and pilot jars.
  Use the workflow's `verify` mode to inspect the bundle before selecting `publish`.
- [ ] Review the intended source tree, list the jar (`jar tf <candidate.jar>`), and inspect its
  embedded POM and manifest. Check that `META-INF/LICENSE` in each jar matches the root `LICENSE`.
  For any copied/adapted source, bundled dependency or other third-party asset, record its origin
  and revision, verify its terms, and retain any required attribution, license and notice text.
  Exclude material whose permissions cannot be confirmed.
- [ ] If sharing a repository rather than a snapshot, review the history that recipients would
  receive: older revisions still contain the former suite. A working-tree replacement does not
  establish the provenance or license of those revisions.
