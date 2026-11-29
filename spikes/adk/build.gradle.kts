plugins {
    kotlin("jvm")
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(project(":"))
    api("com.google.adk:google-adk:${property("adkVersion")}")
    // To check that graph checkpoints and a session can share one store.
    testImplementation(project(":spikes:langgraph4j"))
    testImplementation(kotlin("test"))
    testImplementation(platform("org.junit:junit-bom:5.10.5"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
}
