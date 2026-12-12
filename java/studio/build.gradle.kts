// The part of Partition Studio learners do not write, for Java programs.
plugins {
    `java-library`
}

dependencies {
    // DataSource and HikariDataSource are part of studio's API.
    api(libs.hikari)
    implementation(libs.jackson.databind)
    implementation(libs.jackson.jsr310)
    runtimeOnly(libs.postgresql)
    // Kafka clients log through SLF4J; simplelogger.properties keeps them quiet.
    runtimeOnly(libs.slf4j.simple)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

tasks.test {
    useJUnitPlatform()
}
