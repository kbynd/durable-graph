// The program the README starts with. `./gradlew -q :examples:quickstart:run` runs it, kills it and runs it again.
plugins {
    kotlin("jvm")
    application
}

repositories {
    mavenCentral()
}

dependencies {
    // All that Quickstart.kt needs, with the driver.
    implementation(project(":runner-postgres"))
    implementation("org.postgresql:postgresql:${property("postgresDriverVersion")}")
    // For Demo.kt, so that it needs no Docker and no Postgres of yours.
    implementation(platform("io.zonky.test.postgres:embedded-postgres-binaries-bom:${property("postgresBinariesVersion")}"))
    implementation("io.zonky.test:embedded-postgres:${property("embeddedPostgresVersion")}")
    runtimeOnly("io.zonky.test.postgres:embedded-postgres-binaries-darwin-arm64v8")
    runtimeOnly("org.slf4j:slf4j-nop:2.0.20")
    testImplementation(project(":testkit"))
    testImplementation(kotlin("test"))
    testImplementation(kotlin("test-junit5"))
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

application {
    mainClass.set("DemoKt")
}

tasks.test {
    useJUnitPlatform()
    // The README and the guide show the program, and a test checks that they still do.
    inputs.files(rootProject.file("README.md"), rootProject.file("docs/user-guide.md"))
    systemProperty("repo", rootDir.path)
}
