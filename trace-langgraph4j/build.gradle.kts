plugins {
    kotlin("jvm")
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    // Both appear in the public API: GraphDef and TraceStep, AgentState and Channel.
    api(project(":"))
    api("org.bsc.langgraph4j:langgraph4j-core:${property("langgraph4jVersion")}")
    testImplementation(kotlin("test"))
    testImplementation(platform("org.junit:junit-bom:5.10.5"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testRuntimeOnly("org.slf4j:slf4j-nop:2.0.16")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
}
