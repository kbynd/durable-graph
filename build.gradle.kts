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
    testImplementation(platform("org.junit:junit-bom:5.10.5"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
}
