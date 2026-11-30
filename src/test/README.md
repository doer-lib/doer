# Doer tests

## Kinds of tests

Tests are organized into several levels, each targeting a specific system under test (SUT).

| Kind | System under test | Examples | Package |
|---|---|---|---|
| Unit | Tests run the library's own code in the test JVM, without annotation processing. | `DoerServiceTest` | `com.doer` |
| SQL | Tests execute both library-provided and processor-generated SQL against a PostgreSQL Testcontainer using a test application compiled with the built library's annotation processor. | `DoerServiceJdbcITCase` | `com.doer` |
| Annotation processing | Tests compile code snippets with `javac` and `DoerProcessor`, checking compiler messages, generated files, and execution of the compiled code. | `GeneratorITCase`, `GeneratorErrorsITCase` | `com.doer.processor` |
| Generated code, build tools | The Transit Sims test application, with beans manually wired by Main, is built with each build tool and run in a separate JVM. | `JavacGeneratedCodeITCase`, `MavenGeneratedCodeITCase` | `com.doer.generatedcode` |
| Generated code, runtimes | The same checks are performed on Transit Sims deployed to each runtime. | `GeneratedCodeE2E` | `com.doer.generatedcode` |
| Runtime Functional Tests | Verify that the deployed application correctly handles transactions, exceptions, concurrent task execution, REST requests, and runtime restarts. | `TransactionsE2E`, `ConcurrencyE2E` | `com.doer.e2e` |

## Naming Convention

| Suffix | Runner | Where in CI |
|---|---|---|
| `*Test` | surefire, `mvn test` | job `java-compatibility`: JDK 17, 21, 25, 27 |
| `*ITCase` | failsafe, `mvn verify`, one JVM per class | job `java-compatibility`: JDK 17, 21, 25, 27 |
| `*E2E` | failsafe in the profile `e2e`, `mvn verify -Ddoer.e2e.runtime=<runtime>`, one JVM for all classes | job `runtime-e2e`: one runtime per job, JDK 25 |

## The same checks for build tools and runtimes

The checks of the generated code are `@Test` default methods of the interface [`GeneratedCodeTest`](java/com/doer/generatedcode/GeneratedCodeTest.java). Each implementation builds and starts Transit Sims its own way and implements `runTask(request)`:

```
GeneratedCodeTest                the checks: request → expected response of transitsims.validation.TaskRunner
├── JavacGeneratedCodeITCase     javac       → TransitSimsProcess: java transitsims.Main, JSON Lines over stdin/stdout
├── MavenGeneratedCodeITCase     mvn package → TransitSimsProcess
└── GeneratedCodeE2E             E2eEnvironment: deployed in Docker → POST /api/validation/run-task
```

A new build tool or a new runtime adds an implementation, not tests.

## Test helpers

No base classes for infrastructure. [`com.doer.testkit`](java/com/doer/testkit) has static helpers: `Toolchain` (`javac`, `java`, `mvn`, classpaths from the local Maven repository), `Sources` (sources from text blocks and test resources), `Processes` (runs a command and keeps its output), `Postgres` and `Sql`.

`InWorkspace` binds them to the folder of a test (`writeSource`, `javac`, `java`, `mvn`, `generated`, …). JUnit creates the folder with `@TempDir(factory = Workspaces.class)`: an instance field gives a workspace per test method; a static field with `@TestInstance(PER_CLASS)` gives one per class, built once in `@BeforeAll`.

Workspaces are cleared before a test and kept after it, with the sources, the generated files and the output of every command:

```
target/it-test-workspaces/<class>/[<method>/]   ITCase workspaces
target/it-test-workspaces/_dependencies/        the Jakarta EE API and Parsson for javac
target/e2e-test-workspaces/<runtime>/           the e2e application: a Maven project, the logs of the build, of docker and of each node
```

The ITCase and E2E classes use the doer jar of the current build, `0.0.0-IT-SNAPSHOT`, which `mvn verify` installs in `pre-integration-test`. Before running one of them from the IDE, run `mvn -DskipTests verify`.

## The e2e suite

`E2eEnvironment`, a JUnit extension with one instance per JVM, sets up the environment on first use:

1. Postgres and WireMock in a Docker network (Testcontainers);
2. the `E2eApp` of the runtime (`E2eApp.of(runtime)`) writes a complete Maven project into `target/e2e-test-workspaces/<runtime>`: the sources of Transit Sims and the DB migrations from [`resources/e2e`](resources/e2e), and the files of the runtime from `resources/e2e-<runtime>`;
3. `mvn package -Ddoer.version=<doer.lib.version>`, the doer jar of the tests (`pom.xml` of a runtime has `0.0.0-IT-SNAPSHOT` as the default of `doer.version`, so the work folder also builds in the IDE); the committed migrations `V1`, `V2` must equal the SQL the processor generated, otherwise the test names the file to copy;
4. `docker build -t transitsims-e2e:<runtime>` of the work folder: the `Dockerfile` of the runtime installs the built artifact in the image of the runtime, unpacked and configured, with what the runtime otherwise does at every start (the configuration of WildFly by `server.cli`, the command line of Jetty, the shared class cache and the workarea of Open Liberty). A container then only starts the application;
5. node 1 is `docker run --rm` of that image (with `--cpus 4`, as on a CI runner), started by `ProcessBuilder`; the test waits for `GET /api/validation/info`. The application migrates the database with Flyway and starts Doer.

The tests use REST (RestAssured), JDBC to Postgres and the WireMock client; `stopNode` (SIGTERM, the exit code must be 143), `startNode` (also a second node on the same database), `appLog` and `threadDump`.

When a node is ready and before it is stopped, `AppNode` measures what its container used since its start (CPU time, disk and network I/O, as `docker stats` counts them; the shutdown itself is not counted, a container of `--rm` has no statistics after it exits). When the JVM ends, `E2eEnvironment` writes all containers and their total, with the part until the nodes were ready, to `container-usage.json` of the work folder. CI uploads it with the test reports, and the table *E2E runtimes* of the run summary starts with the sum over the containers of each runtime (node 1, node 2 and restarts), CPU split into startup (until the node was ready) and run. Before a stop `AppNode` also appends `docker diff` of the container to `app-<node>-diff.txt`, with `du -sk` of the added trees and the changed files: what the runtime wrote to its disk.

```
mvn verify -Ddoer.e2e.runtime=quarkus                 # build, run all *E2E classes
mvn verify -Ddoer.e2e.runtime=quarkus -Ddoer.e2e.skip-build=true -Dit.test=SmokeE2E
mvn verify -Ddoer.e2e.runtime=external -Ddoer.e2e.base-url=… -Ddoer.e2e.jdbc-url=… -Ddoer.e2e.wiremock-url=…
```

`external` tests an application that is already running, for example the work folder opened in the IDE under a debugger. Without `doer.e2e.runtime` no `*E2E` class runs; from the IDE the default is `quarkus`.

### Runtimes

Each runtime is one class in [`com.doer.e2e.runtime`](java/com/doer/e2e/runtime) and one folder of test resources, `e2e-<runtime>`. Transit Sims stays the same (Spring Boot compiles it with Spring annotations, see below). The folder has the files the runtime needs as they are in the work folder: `pom.xml` with the versions, `Dockerfile` with the image of the runtime and the start command, the configuration files, the sources added to Transit Sims. `configure` of the class copies each of them to its place in the work folder, with a comment on why; what the class does besides is only code (the Spring annotations, OpenRewrite). These are the settings a Doer user needs in that runtime.

| Runtime | Class and folder | Artifact and image | What the test adds |
|---|---|---|---|
| Quarkus 3 | `QuarkusApp`, [`e2e-quarkus`](resources/e2e-quarkus) | `quarkus-app` in a JRE 25 image | `application.properties`: data source, Flyway at start, `DEBUG` of `com.doer` |
| Spring Boot 4 | `SpringBootApp`, [`e2e-spring-boot`](resources/e2e-spring-boot) | executable jar, extracted (`-Djarmode=tools`), in a JRE 25 image | the sources as a Spring application: `@Scope("prototype")` next to `@Dependent` and the CDI `@Produces`, `@Component` on the JAX-RS classes without a scope, `DEBUG` of `com.doer` in `application.properties`, then OpenRewrite (`rewrite.yml`, run as `rewrite-maven-plugin:runNoFork` in a `git init` work folder: it skips the files git ignores) replaces the CDI annotations with Spring ones. `SpringBootMain.java` (`@Import` of the generated service, a transaction-aware `DataSource`, the `Executor`, the Jersey resources registered from the Spring beans), `DoerLifecycle` as a `SmartLifecycle` (Spring has no `Startup`/`Shutdown` events), `BeanKindTracedInterceptor` as an aspect. OpenRewrite needs JDK 25 to parse Java 25 (it fails on JDK 27) |
| WildFly 41 | `WildflyApp`, [`e2e-wildfly`](resources/e2e-wildfly) | `ROOT.war`, unpacked, with `.dodeploy`, in the WildFly image configured by `server.cli` | `transitsims-ds.xml` with system properties (WildFly does not read environment variables there); JSON-B instead of Jackson; `server.cli`: `core-threads=200` of the `ManagedExecutorService` (by default as many as processors), `FINE` of `com.doer` and `DEBUG` of the console handler; a start command with `exec` (`standalone.sh` turns the exit code 143 into 0), made by `sed` in the `Dockerfile` |
| Open Liberty 26 | `OpenLibertyApp`, [`e2e-open-liberty`](resources/e2e-open-liberty) | `ROOT.war`, unpacked, `server.xml` and the driver in the Open Liberty image, after `configure.sh` of the image | `server.xml`: features, data source, context root `/`, INFO on the console and the trace of `com.doer.*=fine` on stdout, `coreThreads=200`; `flyway.location` (how Flyway finds a location in Liberty) |
| Jetty 12 | `JettyApp`, [`e2e-jetty`](resources/e2e-jetty) | `ROOT.war` with Weld, Jersey, Narayana and Agroal, unpacked, in the Jetty image with the modules of Jakarta EE 11 and `jetty.start` | `beans.xml` with the mode `all` (Jersey makes resources without a scope CDI beans only if CDI discovers them), `web.xml`, a transactional `DataSource` of Agroal and Narayana, the `Executor`, `logging.properties` with the format and `FINE` of `com.doer` |
| Helidon MP 4 | `HelidonApp`, [`e2e-helidon`](resources/e2e-helidon) | jar and `libs` in a JRE 25 image | `pom.xml` with the parent `helidon-mp` (Helidon 27 has no MP) and the JTA integration of Helidon (Narayana); `beans.xml` with the mode `all`, as in Jetty; `microprofile-config.properties`: port and database (MicroProfile Config reads the `E2E_DB_*` variables); a transactional `DataSource` of Agroal and Narayana (the one of Helidon, Hikari, is not transactional, and its JTA wrapper `JtaAdaptingDataSource` takes a new connection for each `getConnection()` in a transaction), the `Executor`; `DoerLifecycle` and `FlywayMigration` on `@Initialized`/`@BeforeDestroyed(ApplicationScoped.class)` (Helidon fires `Startup` after its web server accepts requests); `logging.properties` with the console handler of Helidon on stdout and `FINE` of `com.doer` |

WildFly, Open Liberty, Jetty and Helidon add `FlywayMigration.java` (an observer called before the one that starts Doer) and `Producers.java`; all but Helidon build `ROOT.war`. Each has its own copy of them and of `pom.xml`, so that a diff of two folders (or of two classes) shows how the runtimes differ. In the servers `Producers.java` produces the `DataSource` and the `ManagedExecutorService` from JNDI, and `BeanKindSingleton`, because `@jakarta.inject.Singleton` alone is not a bean defining annotation.

Every runtime writes the FINE messages of `com.doer` to the console: `ConcurrencyE2E.queues__should_grow_and_shrink` reads the limits of the sub-queues from the message of each load (`limit:` under `Queues loaded by sub-queue`).

### Known flaky tests

`ConcurrencyE2E.queues__should_grow_and_shrink` (WildFly) and `concurrency_10_should_run_10_methods_in_parallel` (Open Liberty) depend on timing and sometimes fail with `--cpus 4`. They stay as they are until Doer's scheduling is improved.
