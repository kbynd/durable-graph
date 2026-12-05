// A refund desk: a worked example of durable-graph. See README.md.
plugins {
    kotlin("jvm")
    application
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(project(":runner"))
    implementation(project(":checkpoint-saver"))
    implementation(project(":store-postgres"))
    implementation(project(":trace-langgraph4j"))
    implementation("com.zaxxer:HikariCP:7.1.0")
    implementation("org.postgresql:postgresql:${property("postgresDriverVersion")}")
    // So that `db` needs no Docker and no Postgres of yours.
    implementation(platform("io.zonky.test.postgres:embedded-postgres-binaries-bom:${property("postgresBinariesVersion")}"))
    implementation("io.zonky.test:embedded-postgres:${property("embeddedPostgresVersion")}")
    runtimeOnly("io.zonky.test.postgres:embedded-postgres-binaries-darwin-arm64v8")
    runtimeOnly("org.slf4j:slf4j-nop:2.0.16")
    testImplementation(project(":testkit"))
    testImplementation(kotlin("test"))
    testImplementation(kotlin("test-junit5"))
    testImplementation(platform("org.junit:junit-bom:5.10.5"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

application {
    mainClass.set("refunds.MainKt")
}

tasks.test {
    useJUnitPlatform()
}
