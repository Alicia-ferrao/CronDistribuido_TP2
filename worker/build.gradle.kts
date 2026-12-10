plugins { application }

dependencies {
    implementation("com.rabbitmq:amqp-client:5.37.0")
    implementation("com.google.code.gson:gson:2.11.0")
    implementation("org.slf4j:slf4j-simple:2.0.16")
}

application { mainClass.set("isel.cd.worker.WorkerMain") }

tasks.jar {
    archiveFileName.set("worker.jar")
    manifest {
        attributes["Main-Class"] = "isel.cd.worker.WorkerMain"
    }
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    from({
        configurations.runtimeClasspath.get().filter { it.name.endsWith(".jar") }.map { zipTree(it) }
    })
}