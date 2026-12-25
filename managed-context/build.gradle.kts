plugins {
    kotlin("jvm")
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    // Both sides it joins: ADK sessions and their compaction, and LangGraph4j's stock agent.
    api(project(":adk-session"))
    api("org.bsc.langgraph4j:langgraph4j-langchain4j-agentexecutor:${property("langgraph4jVersion")}")
    testImplementation(project(":agent-tools"))
    testImplementation(project(":runner"))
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
