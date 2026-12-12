plugins {
    application
}

dependencies {
    implementation(project(":java:studio"))
    implementation(libs.iceberg.core)
    implementation(libs.iceberg.data)
    implementation(libs.iceberg.parquet)
    implementation(libs.iceberg.aws)
    implementation(libs.hadoop.client.api)
    compileOnly(libs.parquet.column)
    runtimeOnly(libs.iceberg.aws.bundle)
    runtimeOnly(libs.hadoop.client.runtime)
    // Iceberg registers its generic writers for every format at once and
    // skips them all when ORC's classes are missing.
    runtimeOnly(libs.iceberg.orc)
}

application {
    mainClass = "maintenance.TableMaintenance"
}
