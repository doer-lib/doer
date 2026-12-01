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

| Suffix | Runner | CI execution |
|---|---|---|
| `*Test` | Surefire, `mvn test` | Job `java-compatibility` — JDK 17, 21, 25, 27 |
| `*ITCase` | Failsafe, `mvn verify` — a separate JVM per test class | Job `java-compatibility` — JDK 17, 21, 25, 27 |
| `*E2E` | Failsafe, `e2e` profile: `mvn verify -Ddoer.e2e.runtime=<runtime>` — tests run against the deployed application | Job `runtime-e2e` — _Quarkus_, _Spring Boot_, _WildFly_, _Open Liberty_, _Jetty_, _Helidon_ |

## Test helpers

Test infrastructure is provided by `com.doer.testkit` ([source](java/com/doer/testkit)). It contains helpers for managing test workspaces, compiling and running code, executing commands, accessing test sources, and working with PostgreSQL.

The ITCase and E2E tests use the Doer jar from the current build, installed into the local Maven repository as `0.0.0-IT-SNAPSHOT`. This is configured in `pom.xml` using `maven-install-plugin`, bound to the `pre-integration-test` phase.

Before running `ITCase` or `E2E` tests from the IDE, run the following command to install the jar:

```bash
mvn -DskipTests verify
```

## Running tests

**Unit tests**

```bash
mvn test
```

**Unit + integration tests**

```bash
mvn verify
```

**E2E tests**

```bash
mvn verify -Ddoer.e2e.runtime=quarkus
```

**E2E retest (without rebuilding)**

```bash
mvn verify -Ddoer.e2e.skip-build=true -Ddoer.e2e.runtime=quarkus
```

Supported values for `doer.e2e.runtime` are `quarkus`, `spring-boot`, `wildfly`, `open-liberty`, `jetty`, and `helidon`.

## Test artifacts and logs

Test workspaces and logs are kept after each test run for inspection, including after failures.

- `target/it-test-workspaces/` — integration test workspaces.
- `target/e2e-test-workspaces/` — E2E test workspaces.

## Known flaky tests

`ConcurrencyE2E.queues__should_grow_and_shrink` (WildFly) and `concurrency_10_should_run_10_methods_in_parallel` (Open Liberty) depend on timing and sometimes fail with `--cpus 4`. They stay as they are until Doer's scheduling is improved.
