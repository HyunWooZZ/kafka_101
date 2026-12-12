// Settings shared by the studio library and every level program.
subprojects {
    repositories {
        // Confluent's serializers are not on Maven Central, so ask Confluent
        // first for its own group: asking Maven Central first can end in an
        // HTTP 429 that fails the build before Confluent is tried. (Some
        // io.confluent modules, such as logredactor, are only on Maven Central.)
        maven("https://packages.confluent.io/maven/") {
            content { includeGroup("io.confluent") }
        }
        // Google's mirror of Maven Central next: Maven Central answers HTTP
        // 429 when every CI level job downloads dependencies at once.
        maven("https://maven-central.storage-download.googleapis.com/maven2/")
        mavenCentral()
    }

    // Confluent's serializers depend on Confluent's own build of
    // kafka-clients (8.x-ccs), which Gradle would pick as the newer version.
    // Keep the Apache client that matches the brokers.
    configurations.configureEach {
        resolutionStrategy.eachDependency {
            if (requested.group == "org.apache.kafka" && requested.name == "kafka-clients") {
                useVersion(rootProject.extensions.getByType<VersionCatalogsExtension>()
                    .named("libs").findVersion("kafka").get().requiredVersion)
            }
        }
    }

    pluginManager.withPlugin("java") {
        tasks.withType<JavaCompile>().configureEach {
            options.release = 25
            options.encoding = "UTF-8"
        }
    }

    // Programs run as several instances at once in a 16 GB Codespace, so
    // each JVM gets a small heap and a small collector.
    pluginManager.withPlugin("application") {
        extensions.configure<JavaApplication> {
            applicationDefaultJvmArgs = listOf("-Xmx128m", "-XX:+UseSerialGC")
        }
    }
}
