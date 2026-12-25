// A trip planner: a worked example of durable-graph. See README.md.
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
    // The agent that reads messages, its conversation, and what is remembered about a customer.
    implementation(project(":managed-context"))
    implementation(project(":adk-session"))
    implementation(project(":graph-context"))
    // Metrics and spans, printed by the OpenTelemetry SDK.
    implementation(project(":otel"))
    implementation("io.opentelemetry:opentelemetry-sdk:1.45.0")
    // An optional real model: TRIPS_MODEL=ollama or openai. The adapter lets ADK's summariser use it too.
    implementation("com.google.adk:google-adk-langchain4j:${property("adkVersion")}")
    implementation("dev.langchain4j:langchain4j-ollama:${property("langchain4jVersion")}")
    implementation("dev.langchain4j:langchain4j-open-ai:${property("langchain4jVersion")}")
    implementation("com.zaxxer:HikariCP:7.1.0")
    implementation("org.postgresql:postgresql:${property("postgresDriverVersion")}")
    // So that `db` needs no Docker and no Postgres of yours.
    implementation(platform("io.zonky.test.postgres:embedded-postgres-binaries-bom:${property("postgresBinariesVersion")}"))
    implementation("io.zonky.test:embedded-postgres:${property("embeddedPostgresVersion")}")
    runtimeOnly("io.zonky.test.postgres:embedded-postgres-binaries-darwin-arm64v8")
    runtimeOnly("org.slf4j:slf4j-nop:2.0.16")
    testImplementation(project(":testkit"))
    testImplementation("io.opentelemetry:opentelemetry-sdk-testing:1.45.0")
    testImplementation(kotlin("test"))
    testImplementation(kotlin("test-junit5"))
    testImplementation(platform("org.junit:junit-bom:5.10.5"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

application {
    mainClass.set("trips.MainKt")
}

tasks.test {
    useJUnitPlatform()
}
