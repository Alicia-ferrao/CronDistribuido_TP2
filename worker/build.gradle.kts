plugins { application }

dependencies {
    implementation("com.rabbitmq:amqp-client:5.37.0")
    implementation("com.google.code.gson:gson:2.11.0")
    implementation("org.slf4j:slf4j-simple:2.0.16")
}

application { mainClass.set("isel.cd.worker.WorkerMain") }
