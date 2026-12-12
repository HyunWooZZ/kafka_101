plugins {
    application
}

dependencies {
    implementation(project(":java:studio"))
    implementation(libs.kafka.clients)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.launcher)
}

application {
    mainClass = "purchases.PurchaseService"
}

tasks.test {
    useJUnitPlatform()
}
