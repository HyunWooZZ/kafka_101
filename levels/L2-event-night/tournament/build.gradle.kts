plugins {
    application
}

dependencies {
    implementation(project(":java:studio"))
    implementation(libs.kafka.clients)
}

application {
    mainClass = "tournament.TournamentShipper"
}
