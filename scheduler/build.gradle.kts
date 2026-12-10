plugins {
    application
}

application {
    mainClass.set("isel.cd.scheduler.SchedulerMain")
}

dependencies {
    implementation(project(":contracts"))
    implementation(files("libs/spread-5.0.1.jar"))
    implementation("com.rabbitmq:amqp-client:5.21.0")
    implementation("com.google.code.gson:gson:2.10.1")
    implementation("io.grpc:grpc-netty-shaded:1.68.1")
    implementation("io.grpc:grpc-protobuf:1.68.1")
    implementation("io.grpc:grpc-stub:1.68.1")
    compileOnly("javax.annotation:javax.annotation-api:1.3.2")
}

tasks.jar {
    archiveFileName.set("scheduler.jar")
    manifest {
        attributes["Main-Class"] = "isel.cd.scheduler.SchedulerMain"
    }
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    from({
        configurations.runtimeClasspath.get().filter { it.name.endsWith(".jar") }.map { zipTree(it) }
    })
}