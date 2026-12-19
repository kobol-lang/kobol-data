description = "Vendor-neutral messaging envelope, acknowledgement, publisher, and handler contracts."

dependencies {
    api(project(":kobol-data-core"))

    testImplementation(project(":kobol-data-jdbc"))
}
