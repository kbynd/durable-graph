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

// ./gradlew :runner:load   (see docs/load-testing.md; -Dload.* properties are passed on)
tasks.register<JavaExec>("load") {
    description = "Measures runs per second through Runner on Postgres, and resume time against log length."
    mainClass.set("durable.runner.LoadBenchmarkKt")
    classpath = sourceSets.test.get().runtimeClasspath
    javaLauncher.set(javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(17)) })
    // The same heap every time, so that a collection does not come at a different moment on another machine.
    jvmArgs("-Xms2g", "-Xmx2g", "-XX:+UseG1GC")
    systemProperties(System.getProperties().filter { (k, _) -> k.toString().startsWith("load.") }.mapKeys { it.key.toString() })
}
