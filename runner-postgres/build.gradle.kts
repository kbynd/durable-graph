plugins {
    kotlin("jvm")
    `java-library`
}

repositories {
    mavenCentral()
}

dependencies {
    // The runner it returns, and the store and queue it runs on.
    api(project(":runner"))
    api(project(":store-postgres"))
    testImplementation(project(":testkit"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
}
