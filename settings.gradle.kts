pluginManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
    id("com.gradleup.nmcp.settings") version "1.6.2"
}

rootProject.name = "kobol-data"

nmcpSettings {
    centralPortal {
        username = System.getenv("MAVEN_CENTRAL_USERNAME").orEmpty()
        password = System.getenv("MAVEN_CENTRAL_PASSWORD").orEmpty()
        publicationName = "kobol-data"
    }
}

include("kobol-data-core")
include("kobol-data-jdbc")
include("kobol-data-pool-8")
include("kobol-data-pool")
include("kobol-data-jpa")
include("kobol-data-hibernate")
include("kobol-data-messaging")
include("kobol-data-rabbitmq")
include("kobol-data-kafka")
include("kobol-data-kafka-8")
