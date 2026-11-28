plugins {
    kotlin("jvm") version "2.0.21"
}

repositories {
    mavenCentral()
}

dependencies {
    // Core has no third-party dependencies: JDBC comes from java.sql, and the
    // Postgres driver is supplied by whoever builds the DataSource.
    testImplementation(kotlin("test"))
}

tasks.test {
    useJUnitPlatform()
}
