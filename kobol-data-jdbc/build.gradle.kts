description = "JDBC transaction, query, stream, batch, and pagination adapter for Kobol data contracts."

dependencies {
    api(project(":kobol-data-core"))
    testImplementation(libs.postgresql)
}
