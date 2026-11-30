plugins {
    kotlin("jvm")
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    // Both sides it joins: user state from ADK sessions, into LangGraph4j graphs.
    api(project(":adk-session"))
    api("org.bsc.langgraph4j:langgraph4j-core:${property("langgraph4jVersion")}")
    testImplementation(project(":testkit"))
    testImplementation(project(":store-postgres"))
    testImplementation(project(":checkpoint-saver"))
    testImplementation("com.zaxxer:HikariCP:7.1.0")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
}
