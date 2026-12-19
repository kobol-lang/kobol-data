description = "Hibernate ORM implementation of the Kobol JPA repository and transaction contracts."

dependencies {
    api(project(":kobol-data-core"))
    api(project(":kobol-data-jpa"))
    implementation(libs.hibernate.core)
    implementation(libs.tomlj)
    testImplementation(libs.flyway.core)
    testRuntimeOnly(libs.slf4j.simple.modern)
}
