plugins {
    kotlin("jvm")
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    api(project(":checkpoint-saver"))
    testImplementation(project(":testkit"))
    // For an example agent that is killed mid-run.
    testImplementation(project(":adk-session"))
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

