// One build for every Java program learners write (levels/<level>/<program>)
// and the shared studio library. quest builds a level's program with
// ./gradlew :levels:<level>:<program>:installDist.
rootProject.name = "kafka-quest"

include(":java:studio")

// Every directory under levels/<level>/ with a build.gradle.kts is a program.
rootDir.resolve("levels").listFiles().orEmpty().sorted().forEach { level ->
    level.listFiles().orEmpty().sorted()
        .filter { it.resolve("build.gradle.kts").isFile }
        .forEach { include(":levels:${level.name}:${it.name}") }
}
