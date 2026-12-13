
import java.util.zip.ZipFile

plugins {
    application
}

val grpcVersion = "1.68.1"

dependencies {
    implementation(project(":contracts"))
    implementation("io.grpc:grpc-netty-shaded:$grpcVersion")
    implementation("io.grpc:grpc-protobuf:$grpcVersion")
    implementation("io.grpc:grpc-stub:$grpcVersion")
    compileOnly("javax.annotation:javax.annotation-api:1.3.2")
}

application {
    mainClass.set("isel.cd.client.ClientApp")
}

tasks.named<JavaExec>("run") {
    standardInput = System.`in`
}

// Junta os descritores ServiceLoader das dependências gRPC.
val mergedServicesDir =
    layout.buildDirectory.dir("generated/merged-services")

val mergeRuntimeServices = tasks.register("mergeRuntimeServices") {

    val runtimeClasspath =
        configurations.named("runtimeClasspath")

    inputs.files(runtimeClasspath)
    outputs.dir(mergedServicesDir)

    doLast {
        val outputDir = mergedServicesDir.get().asFile

        outputDir.deleteRecursively()

        val merged =
            sortedMapOf<String, LinkedHashSet<String>>()

        runtimeClasspath.get().files
            .filter { file ->
                file.isFile &&
                        file.extension.equals("jar", ignoreCase = true)
            }
            .forEach { jarFile ->

                ZipFile(jarFile).use { zip ->

                    val entries = zip.entries()

                    while (entries.hasMoreElements()) {

                        val entry = entries.nextElement()

                        if (
                            !entry.isDirectory &&
                            entry.name.startsWith("META-INF/services/")
                        ) {
                            val serviceName =
                                entry.name.removePrefix("META-INF/services/")

                            val providers =
                                merged.getOrPut(serviceName) {
                                    linkedSetOf()
                                }

                            zip.getInputStream(entry)
                                .bufferedReader(Charsets.UTF_8)
                                .useLines { lines ->

                                    lines
                                        .map { line ->
                                            line.substringBefore('#').trim()
                                        }
                                        .filter { provider ->
                                            provider.isNotEmpty()
                                        }
                                        .forEach { provider ->
                                            providers.add(provider)
                                        }
                                }
                        }
                    }
                }
            }

        merged.forEach { (serviceName, providers) ->

            val target = outputDir.resolve(serviceName)

            target.parentFile.mkdirs()

            target.writeText(
                providers.joinToString("\n", postfix = "\n"),
                Charsets.UTF_8
            )
        }
    }
}

tasks.jar {

    dependsOn(mergeRuntimeServices)

    archiveFileName.set("client.jar")

    manifest {
        attributes["Main-Class"] = "isel.cd.client.ClientApp"
    }

    duplicatesStrategy = DuplicatesStrategy.EXCLUDE

    from({
        configurations.getByName("runtimeClasspath")
            .filter { it.name.endsWith(".jar") }
            .map {
                zipTree(it).matching {
                    exclude("META-INF/services/**")
                }
            }
    })

    from(mergedServicesDir) {
        into("META-INF/services")
    }
}
