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

// The same tests again, with checkpoints stored as changes and a whole one every third.
val deltaTest by tasks.registering(Test::class) {
    description = "Runs the tests with checkpoints stored as changes."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform()
    systemProperty("durable.snapshotEvery", "3")
}
tasks.check { dependsOn(deltaTest) }

