plugins {
    kotlin("jvm") version "2.5.0"
    `java-library`
    `maven-publish`
    signing
    id("org.jetbrains.kotlinx.binary-compatibility-validator") version "0.18.2"
}

allprojects {
    group = "io.github.kbynd"
    version = rootProject.property("version") as String

    // The library's own modules share helpers that outsiders must opt in to use.
    pluginManager.withPlugin("org.jetbrains.kotlin.jvm") {
        extensions.configure<org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension> {
            compilerOptions.optIn.add("durable.InternalDurableApi")
        }
    }

    // CI runs the tests on another JDK with -PtestJdk=21. The code is still compiled for 17.
    val testJdk = providers.gradleProperty("testJdk")
    if (testJdk.isPresent) {
        tasks.withType<Test>().configureEach {
            javaLauncher.set(
                project.extensions.getByType<JavaToolchainService>().launcherFor {
                    languageVersion.set(JavaLanguageVersion.of(testJdk.get().toInt()))
                }
            )
        }
    }
}

repositories {
    mavenCentral()
}

dependencies {
    // Core has no third-party dependencies: JDBC comes from java.sql, and the
    // Postgres driver is supplied by whoever builds the DataSource.
    testImplementation(kotlin("test"))
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
}

// ---- Public API baseline ----------------------------------------------------
//
// `apiCheck` (part of `build`) fails when a published module's public API differs from the
// `api/*.api` files; `./gradlew apiDump` rewrites them. A change to those files in a review
// is the API change: read it as one. @InternalDurableApi declarations are left out.
apiValidation {
    ignoredProjects.addAll(listOf("testkit", "model-tests", "quickstart", "refund-desk", "trip-planner", "langgraph4j", "adk", "postgres-saver"))
    nonPublicMarkers.add("durable.InternalDurableApi")
}

// ---- Publishing -------------------------------------------------------------
//
// Published: core (this project) and the modules below. Not published: testkit
// (it bundles a Postgres binary for one platform), model-tests, spikes, examples.
val published = setOf(
    "trace-langgraph4j", "store-postgres", "checkpoint-saver", "runner", "runner-postgres",
    "adk-session", "graph-context", "otel", "blob-s3", "agent-tools", "managed-context",
)

fun Project.configurePublishing() {
    apply(plugin = "maven-publish")
    apply(plugin = "signing")

    // Only what a published module exposes is public: say so in the code.
    pluginManager.withPlugin("org.jetbrains.kotlin.jvm") {
        extensions.configure<org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension> {
            explicitApi()
            // Not the compiler's own version: a module built for 2.5 can only be used from Kotlin 2.4 on.
            coreLibrariesVersion = "2.2.21"
            compilerOptions {
                languageVersion.set(org.jetbrains.kotlin.gradle.dsl.KotlinVersion.KOTLIN_2_2)
                apiVersion.set(org.jetbrains.kotlin.gradle.dsl.KotlinVersion.KOTLIN_2_2)
            }
        }
    }

    pluginManager.withPlugin("java-library") {
        extensions.configure<JavaPluginExtension> {
            withSourcesJar()
            withJavadocJar()
        }
    }

    val artifact = if (this == rootProject) "durable-graph" else "durable-graph-${name}"
    extensions.configure<BasePluginExtension> { archivesName.set(artifact) }

    extensions.configure<PublishingExtension> {
        publications {
            create<MavenPublication>("maven") {
                artifactId = artifact
                pluginManager.withPlugin("java-library") { from(components["java"]) }
                pom {
                    name.set(artifact)
                    description.set(
                        "Causal trace, durable event log and context layers for LangGraph4j graphs.",
                    )
                    url.set("https://github.com/kbynd/durable-graph")
                    licenses {
                        license {
                            name.set("The Apache License, Version 2.0")
                            url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                        }
                    }
                    developers {
                        developer {
                            id.set("kbynd")
                            name.set("kbynd")
                            url.set("https://github.com/kbynd")
                        }
                    }
                    scm {
                        url.set("https://github.com/kbynd/durable-graph")
                        connection.set("scm:git:https://github.com/kbynd/durable-graph.git")
                        developerConnection.set("scm:git:ssh://git@github.com/kbynd/durable-graph.git")
                    }
                    issueManagement {
                        system.set("GitHub")
                        url.set("https://github.com/kbynd/durable-graph/issues")
                    }
                }
            }
        }
        repositories {
            // ./gradlew publishAllPublicationsToLocalRepository: a look at what would be uploaded.
            maven {
                name = "local"
                url = uri(rootProject.layout.buildDirectory.dir("repo"))
            }
            // Release builds (see .github/workflows/release.yml) publish here.
            val token = System.getenv("GITHUB_TOKEN")
            if (token != null) {
                maven {
                    name = "GitHubPackages"
                    url = uri("https://maven.pkg.github.com/kbynd/durable-graph")
                    credentials {
                        username = System.getenv("GITHUB_ACTOR")
                        password = token
                    }
                }
            }
        }
    }

    // Signed only when a key is supplied (ORG_GRADLE_PROJECT_signingKey and
    // ORG_GRADLE_PROJECT_signingPassword), so a plain build needs no GPG.
    extensions.configure<SigningExtension> {
        val key = findProperty("signingKey") as String?
        isRequired = false
        if (key != null) {
            useInMemoryPgpKeys(key, findProperty("signingPassword") as String?)
            sign(extensions.getByType<PublishingExtension>().publications["maven"])
        }
    }
}

configurePublishing()
subprojects {
    if (name in published) configurePublishing()
}
