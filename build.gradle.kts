// Settings shared by the studio library and every level program.
subprojects {
    repositories {
        mavenCentral()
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
