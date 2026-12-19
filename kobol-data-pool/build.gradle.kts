description = "HikariCP 7 datasource adapter for Java 17 and 21."

dependencies {
    api(project(":kobol-data-core"))
    implementation(libs.hikari7)
    testImplementation(project(":kobol-data-jdbc"))
    testRuntimeOnly(libs.slf4j.simple.modern)
}
