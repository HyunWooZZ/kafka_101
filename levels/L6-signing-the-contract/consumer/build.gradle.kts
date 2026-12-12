plugins {
    application
}

dependencies {
    implementation(project(":java:studio"))
    implementation(libs.kafka.clients)
    implementation(libs.kafka.avro.serializer)
}

application {
    mainClass = "consumer.LiveOpsConsumer"
}
