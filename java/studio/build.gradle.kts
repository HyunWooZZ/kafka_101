// The part of Partition Studio learners do not write, for Java programs.
plugins {
    `java-library`
}

dependencies {
    // DataSource and HikariDataSource are part of studio's API.
    api(libs.hikari)
    // Schemas.gameEvent returns an Avro Schema; the version comes with
    // Confluent's serializer, which every Avro level uses.
    api(libs.kafka.avro.serializer)
    implementation(libs.jackson.databind)
    implementation(libs.jackson.jsr310)
    runtimeOnly(libs.postgresql)
    // Kafka clients log through SLF4J; simplelogger.properties keeps them quiet.
    runtimeOnly(libs.slf4j.simple)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

// One copy of the game event schemas: internal/act2/schema/avsc, which the Go
// tools embed too.
tasks.processResources {
    from(rootDir.resolve("internal/act2/schema/avsc")) {
        into("studio/avsc")
    }
}

tasks.test {
    useJUnitPlatform()
}
