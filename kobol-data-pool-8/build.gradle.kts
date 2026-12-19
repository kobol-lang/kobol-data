description = "HikariCP 4 datasource adapter for the Kobol Java 8 floor."

dependencies {
    api(project(":kobol-data-core"))
    implementation(libs.hikari4)
    testImplementation(project(":kobol-data-jdbc"))
    testRuntimeOnly(libs.slf4j.simple.legacy)
}
