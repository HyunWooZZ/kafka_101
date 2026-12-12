// The part of Partition Studio learners do not write, for Java programs.
plugins {
    `java-library`
}

dependencies {
    // Kafka clients log through SLF4J; simplelogger.properties keeps them quiet.
    runtimeOnly(libs.slf4j.simple)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

tasks.test {
    useJUnitPlatform()
}
