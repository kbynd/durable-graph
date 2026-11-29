plugins {
    kotlin("jvm")
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    api(project(":"))
    api("com.google.adk:google-adk:${property("adkVersion")}")
    testImplementation(project(":testkit"))
    testImplementation(project(":store-postgres"))
    // To check that graph checkpoints and sessions work from one store.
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
