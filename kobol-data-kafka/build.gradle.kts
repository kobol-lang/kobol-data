description = "Kafka 4 publisher and consumer adapter for Kobol messaging contracts."

dependencies {
    api(project(":kobol-data-messaging"))
    implementation(libs.kafka.clients)

    testImplementation(project(":kobol-data-jdbc"))
}
