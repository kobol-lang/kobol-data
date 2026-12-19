description = "RabbitMQ publisher and consumer adapter for Kobol messaging contracts."

dependencies {
    api(project(":kobol-data-messaging"))
    implementation(libs.rabbitmq.client)

    testImplementation(project(":kobol-data-jdbc"))
    testImplementation(libs.rabbitmq.mock)
}
