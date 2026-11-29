// Shared test support: contract tests for stores, and a throwaway Postgres.
plugins {
    kotlin("jvm")
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    api(project(":"))
    api(kotlin("test"))
    api(kotlin("test-junit5"))
    api(platform("org.junit:junit-bom:5.10.5"))
    api(platform("io.zonky.test.postgres:embedded-postgres-binaries-bom:${property("postgresBinariesVersion")}"))
    // Real Postgres binaries run as a local process: no Docker, and no server of yours is touched.
    api("io.zonky.test:embedded-postgres:${property("embeddedPostgresVersion")}")
    runtimeOnly("io.zonky.test.postgres:embedded-postgres-binaries-darwin-arm64v8")
    api("org.postgresql:postgresql:${property("postgresDriverVersion")}")
    runtimeOnly("org.slf4j:slf4j-nop:2.0.16")
}

kotlin {
    jvmToolchain(17)
}

dependencies {
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
}
