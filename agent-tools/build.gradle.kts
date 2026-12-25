plugins {
    kotlin("jvm")
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    // For Effect, and the runner that asks a person about an unknown outcome.
    api(project(":runner"))
    api("org.bsc.langgraph4j:langgraph4j-langchain4j-agentexecutor:${property("langgraph4jVersion")}")
    testImplementation(project(":testkit"))
    testImplementation(project(":store-postgres"))
    testImplementation("com.zaxxer:HikariCP:7.1.0")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
}
