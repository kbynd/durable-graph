plugins {
    kotlin("jvm")
}

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(project(":checkpoint-saver"))
    testImplementation(project(":store-postgres"))
    testImplementation(project(":testkit"))
    testImplementation("org.bsc.langgraph4j:langgraph4j-postgres-saver:${property("langgraph4jVersion")}")
    testImplementation("com.zaxxer:HikariCP:7.1.0")
    testImplementation(kotlin("test"))
    testImplementation(platform("org.junit:junit-bom:5.10.5"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testRuntimeOnly("org.slf4j:slf4j-nop:2.0.20")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
    // Scenario results are printed.
    outputs.upToDateWhen { false }
    testLogging {
        events("passed", "failed")
        showStandardStreams = true
    }
}
