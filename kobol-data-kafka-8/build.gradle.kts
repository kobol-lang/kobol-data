description = "Kafka 3.9 publisher and consumer adapter for Kobol messaging contracts on Java 8."

dependencies {
    api(project(":kobol-data-messaging"))
    implementation(libs.kafka8.clients)

    testImplementation(project(":kobol-data-jdbc"))
}
