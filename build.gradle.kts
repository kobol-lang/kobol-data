import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.plugins.JavaPluginExtension
import org.gradle.api.publish.PublishingExtension
import org.gradle.api.publish.maven.MavenPublication
import org.gradle.api.tasks.SourceSetContainer
import org.gradle.api.tasks.javadoc.Javadoc
import org.gradle.api.tasks.testing.Test
import org.gradle.external.javadoc.StandardJavadocDocletOptions
import org.gradle.jvm.toolchain.JavaLanguageVersion
import org.gradle.jvm.toolchain.JavaToolchainService
import org.gradle.plugins.signing.SigningExtension

plugins {
    base
}

// Version catalog accessor is per-script. Inside `subprojects` the receiver is
// the child project, so resolve the catalog once from the root project.
val versionCatalog = extensions.getByType<VersionCatalogsExtension>().named("libs")

fun catalog(alias: String) = versionCatalog.findLibrary(alias).orElseThrow {
    IllegalStateException("Missing version catalog library '$alias'")
}

allprojects {
    group = "org.kobol-lang.data"
    version = property("kobolVersion") as String
    repositories {
        mavenCentral()
    }
}

subprojects {
    apply(plugin = "java-library")
    apply(plugin = "maven-publish")
    apply(plugin = "signing")

    // Public contracts and the JDBC foundation stay on the Java 8 floor.
    // Modern adapters raise the floor only in their own module.
    val javaRelease = when (project.name) {
        "kobol-data-pool", "kobol-data-jpa", "kobol-data-hibernate", "kobol-data-kafka" -> 17
        else -> 8
    }
    val maxBytecodeMajor = if (javaRelease == 8) 52 else 61
    val toolchains = project.extensions.getByType<JavaToolchainService>()

    fun launcher(version: Int) = toolchains.launcherFor {
        languageVersion.set(JavaLanguageVersion.of(version))
    }

    repositories {
        mavenCentral()
    }

    extensions.configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(21))
        }
        withSourcesJar()
        withJavadocJar()
    }

    dependencies {
        add("testImplementation", platform(catalog("junit-bom")))
        add("testImplementation", catalog("junit-jupiter"))
        add("testRuntimeOnly", catalog("junit-platform-launcher"))
        add("testImplementation", catalog("h2"))
    }

    tasks.withType<JavaCompile>().configureEach {
        options.release.set(javaRelease)
        options.encoding = "UTF-8"
        options.compilerArgs.addAll(listOf("-Xlint:all", "-Xlint:-options", "-Werror"))
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        maxParallelForks = 1
    }

    tasks.named<Test>("test") {
        javaLauncher.set(launcher(javaRelease))
    }

    val extraTestTasks = (if (javaRelease == 8) listOf(17, 21) else listOf(21)).map { jvm ->
        tasks.register<Test>("testJava$jvm") {
            description = "Run tests on Java $jvm."
            group = "verification"
            val sourceSets = project.extensions.getByType<SourceSetContainer>()
            testClassesDirs = sourceSets.getByName("test").output.classesDirs
            classpath = sourceSets.getByName("test").runtimeClasspath
            javaLauncher.set(launcher(jvm))
        }
    }
    extraTestTasks.zipWithNext().forEach { (earlier, later) ->
        later.configure {
            mustRunAfter(earlier)
        }
    }
    if (extraTestTasks.isNotEmpty()) {
        extraTestTasks.first().configure {
            mustRunAfter(tasks.named<Test>("test"))
        }
    }

    tasks.named("check") {
        dependsOn(extraTestTasks)
    }

    tasks.register("verifyJarContents") {
        description = "Fail if the module jar contains forbidden entries."
        group = "verification"
        dependsOn(tasks.named("jar"))

        doLast {
            val archive = tasks.named<Jar>("jar").get().archiveFile.get().asFile
            check(archive.isFile) { "Jar not found: $archive" }

            val forbidden = java.util.zip.ZipFile(archive).use { zip ->
                zip.entries().asSequence()
                    .map { it.name }
                    .filter { name ->
                        name.startsWith("org/springframework/") ||
                            name.startsWith("kotlin/") ||
                            name.startsWith("ru/nsk/") ||
                            name == "module-info.class"
                    }
                    .toList()
            }

            check(forbidden.isEmpty()) {
                "${project.name} jar has forbidden entries: $forbidden"
            }
            println("${project.name}: jar content gate passed.")
        }
    }

    tasks.register("verifyDependencies") {
        description = "Fail if runtime dependencies include forbidden stacks."
        group = "verification"

        doLast {
            val configuration = configurations.getByName("runtimeClasspath")
            val artifacts = configuration.resolvedConfiguration.resolvedArtifacts
            val forbidden = artifacts
                .map { it.moduleVersion.id }
                .filter { id ->
                    id.group.startsWith("org.springframework") ||
                        id.group.startsWith("org.jetbrains.kotlin") ||
                        id.group == "ru.nsk" ||
                        id.group.startsWith("ru.nsk.")
                }

            check(forbidden.isEmpty()) {
                "${project.name} has forbidden runtime dependencies: $forbidden"
            }

            if (project.name == "kobol-data-core" || project.name == "kobol-data-messaging") {
                val external = artifacts
                    .map { it.moduleVersion.id }
                    .filter { !it.group.startsWith("org.kobol-lang.data") }
                check(external.isEmpty()) {
                    "${project.name} must have no external runtime dependencies: $external"
                }
            }

            if (project.name == "kobol-data-jpa") {
                val hibernate = artifacts
                    .map { it.moduleVersion.id }
                    .filter { it.group.startsWith("org.hibernate") }
                check(hibernate.isEmpty()) {
                    "kobol-data-jpa must not depend on Hibernate: $hibernate"
                }
            }

            val kafkaAdapters = artifacts
                .map { it.moduleVersion.id }
                .filter {
                    it.group == "org.kobol-lang.data" &&
                        (it.name == "kobol-data-kafka" || it.name == "kobol-data-kafka-8")
                }
            check(kafkaAdapters.size <= 1) {
                "${project.name} must not resolve both Kafka adapters: $kafkaAdapters"
            }

            if (project.name == "kobol-data-kafka" || project.name == "kobol-data-kafka-8") {
                val versionAlias = if (project.name == "kobol-data-kafka") "kafka" else "kafka8"
                val expected = versionCatalog.findVersion(versionAlias).orElseThrow {
                    IllegalStateException("Missing version catalog entry '$versionAlias'")
                }.requiredVersion
                val clients = artifacts
                    .map { it.moduleVersion.id }
                    .filter { it.group == "org.apache.kafka" && it.name == "kafka-clients" }
                check(clients.size == 1) {
                    "${project.name} must resolve exactly one kafka-clients artifact: $clients"
                }
                check(clients[0].version == expected) {
                    "${project.name} must resolve kafka-clients $expected; found ${clients[0].version}."
                }
            }

            println("${project.name}: dependency gate passed.")
        }
    }

    tasks.register("verifyBytecode") {
        description = "Fail if any shipped class exceeds the module bytecode floor."
        group = "verification"
        dependsOn(tasks.named("classes"))

        doLast {
            val dirs = project.extensions.getByType<SourceSetContainer>().getByName("main").output.classesDirs
            val classFiles = dirs.files.flatMap { dir ->
                if (!dir.exists()) {
                    emptyList()
                } else {
                    dir.walkTopDown().filter { it.isFile && it.extension == "class" }.toList()
                }
            }

            check(classFiles.isNotEmpty()) { "No compiled classes found in ${project.name}." }

            classFiles.forEach { file ->
                check(file.name != "module-info.class") {
                    "module-info.class is not allowed: $file"
                }

                val bytes = file.readBytes()
                check(bytes.size >= 8) { "Truncated class file: $file" }
                check(
                    bytes[0] == 0xCA.toByte() &&
                        bytes[1] == 0xFE.toByte() &&
                        bytes[2] == 0xBA.toByte() &&
                        bytes[3] == 0xBE.toByte()
                ) { "Bad class magic: $file" }

                val major = (bytes[6].toInt() and 0xFF) * 256 + (bytes[7].toInt() and 0xFF)
                check(major <= maxBytecodeMajor) {
                    "$file has major $major; ${project.name} requires $maxBytecodeMajor or lower."
                }
            }

            println("${project.name}: bytecode gate passed (${classFiles.size} classes, major <= $maxBytecodeMajor).")
        }
    }

    tasks.register("verifyNoHibernateReferences") {
        description = "Fail if the JPA contract module references a Hibernate type."
        group = "verification"
        dependsOn(tasks.named("classes"))

        doLast {
            if (project.name != "kobol-data-jpa") {
                return@doLast
            }

            val dirs = project.extensions.getByType<SourceSetContainer>().getByName("main").output.classesDirs
            val classFiles = dirs.files.flatMap { dir ->
                if (!dir.exists()) {
                    emptyList()
                } else {
                    dir.walkTopDown().filter { it.isFile && it.extension == "class" }.toList()
                }
            }

            check(classFiles.isNotEmpty()) { "No compiled classes found in ${project.name}." }

            classFiles.forEach { file ->
                val text = String(file.readBytes(), Charsets.ISO_8859_1)
                check(!text.contains("org/hibernate") && !text.contains("org.hibernate")) {
                    "${file.name} references a Hibernate type; keep Hibernate inside kobol-data-hibernate."
                }
            }

            println("${project.name}: no-Hibernate reference gate passed.")
        }
    }

    tasks.withType<Javadoc>().configureEach {
        options.encoding = "UTF-8"
        if (JavaVersion.current().isJava9Compatible) {
            (options as StandardJavadocDocletOptions).addBooleanOption("Xdoclint:none", true)
        }
    }

    tasks.named<Jar>("jar") {
        manifest {
            attributes("Automatic-Module-Name" to project.name.replace('-', '.'))
        }
    }

    extensions.configure<PublishingExtension> {
        publications {
            create<MavenPublication>("mavenJava") {
                from(components["java"])
                pom {
                    name.set("${project.group}:${project.name}")
                    description.set("Kobol data, persistence, messaging, and transaction module.")
                    url.set("https://kobol-lang.org/")
                    licenses {
                        license {
                            name.set("Eclipse Public License - v 2.0")
                            url.set("https://www.eclipse.org/legal/epl-2.0/")
                        }
                    }
                    developers {
                        developer {
                            id.set("mrtinkz")
                            name.set("Kobol Lang")
                            url.set("https://github.com/mrtinkz")
                        }
                    }
                    scm {
                        url.set("https://github.com/kobol-lang/kobol-data")
                        connection.set("scm:git:git://github.com/kobol-lang/kobol-data.git")
                        developerConnection.set(
                            "scm:git:ssh://git@github.com/kobol-lang/kobol-data.git",
                        )
                    }
                }
            }
        }
    }

    val signingKey = providers.gradleProperty("signingInMemoryKey").orNull
    val signingPassword = providers.gradleProperty("signingInMemoryKeyPassword").orNull
    if (!signingKey.isNullOrBlank()) {
        extensions.configure<SigningExtension> {
            useInMemoryPgpKeys(
                providers.gradleProperty("signingInMemoryKeyId").orNull,
                signingKey,
                signingPassword,
            )
            sign(
                extensions.getByType<PublishingExtension>().publications,
            )
        }
    }
}

tasks.register("verifyKafkaBoundary") {
    description = "Keep the Java 17 and Java 8 Kafka adapters apart and on their bytecode floors."
    group = "verification"
    dependsOn(subprojects.map { it.tasks.named("jar") })

    doLast {
        fun adapterPath(dependency: org.gradle.api.artifacts.Dependency): String? = when (dependency) {
            is org.gradle.api.artifacts.ProjectDependency -> dependency.path
            else -> if (dependency.group == "org.kobol-lang.data") ":${dependency.name}" else null
        }

        val java8Modules = listOf(
            "kobol-data-core",
            "kobol-data-jdbc",
            "kobol-data-pool-8",
            "kobol-data-messaging",
            "kobol-data-rabbitmq"
        )

        subprojects.forEach { module ->
            var java17Adapter = false
            var java8Adapter = false
            module.configurations.forEach { configuration ->
                configuration.dependencies.forEach { dependency ->
                    when (adapterPath(dependency)) {
                        ":kobol-data-kafka" -> java17Adapter = true
                        ":kobol-data-kafka-8" -> java8Adapter = true
                    }
                }
            }

            if (module.name in java8Modules) {
                check(!java17Adapter) {
                    "${module.name} must not declare kobol-data-kafka; " +
                        "use kobol-data-kafka-8 for a Java 8 runtime."
                }
            }
            check(!(java17Adapter && java8Adapter)) {
                "${module.name} must not declare both kobol-data-kafka and " +
                    "kobol-data-kafka-8 on one classpath."
            }
        }

        fun jarMajor(path: String): Int {
            val jar = project(path)
                .tasks.named<Jar>("jar")
                .get()
                .archiveFile
                .get()
                .asFile
            check(jar.isFile) { "Kafka adapter jar was not built: $jar" }
            return java.util.zip.ZipFile(jar).use { zip ->
                val entry = zip.entries().asSequence().firstOrNull {
                    it.name.endsWith(".class") && !it.name.endsWith("module-info.class")
                }
                check(entry != null) { "Kafka adapter jar has no classes: $jar" }
                zip.getInputStream(entry).use { input ->
                    val header = ByteArray(8)
                    check(input.read(header) == 8) { "Truncated class in $jar" }
                    (header[6].toInt() and 0xFF) * 256 + (header[7].toInt() and 0xFF)
                }
            }
        }

        val java17Major = jarMajor(":kobol-data-kafka")
        check(java17Major == 61) {
            "kobol-data-kafka must ship Java 17 bytecode (major 61); found $java17Major."
        }

        val java8Major = jarMajor(":kobol-data-kafka-8")
        check(java8Major == 52) {
            "kobol-data-kafka-8 must ship Java 8 bytecode (major 52); found $java8Major."
        }

        println("kobol-data-kafka: Java 17 boundary gate passed.")
        println("kobol-data-kafka-8: Java 8 boundary gate passed.")
    }
}

tasks.register("verifyBytecode") {
    description = "Run bytecode, jar content, dependency, and Kafka adapter boundary gates for all modules."
    group = "verification"
    dependsOn("verifyKafkaBoundary")
    dependsOn(subprojects.flatMap {
        listOf(
            it.tasks.named("verifyBytecode"),
            it.tasks.named("verifyJarContents"),
            it.tasks.named("verifyDependencies"),
            it.tasks.named("verifyNoHibernateReferences")
        )
    })
}
