plugins {
    kotlin("jvm")
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    api(project(":"))
    // For the idempotency key that reused node results are stored under.
    api(project(":trace-langgraph4j"))
    api("org.bsc.langgraph4j:langgraph4j-core:${property("langgraph4jVersion")}")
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

// ./gradlew :checkpoint-saver:benchmark
tasks.register<JavaExec>("benchmark") {
    description = "Measures save and resume times and log growth on a throwaway Postgres."
    mainClass.set("durable.saver.BenchmarkKt")
    classpath = sourceSets.test.get().runtimeClasspath
    javaLauncher.set(javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(17)) })
}
