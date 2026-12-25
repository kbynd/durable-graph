// Tests against a real model. Skipped unless DURABLE_MODEL is set.
plugins {
    kotlin("jvm")
}

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(project(":adk-session"))
    testImplementation(project(":checkpoint-saver"))
    testImplementation(project(":managed-context"))
    testImplementation(project(":store-postgres"))
    testImplementation(project(":testkit"))
    testImplementation("com.google.adk:google-adk-langchain4j:${property("adkVersion")}")
    testImplementation("dev.langchain4j:langchain4j-open-ai:${property("langchain4jVersion")}")
    testImplementation("dev.langchain4j:langchain4j-ollama:${property("langchain4jVersion")}")
    testImplementation("com.zaxxer:HikariCP:7.1.0")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
    // A model's answers are not an input Gradle can see.
    outputs.upToDateWhen { false }
    testLogging {
        events("passed", "failed", "skipped")
        showStandardStreams = true
    }
}
