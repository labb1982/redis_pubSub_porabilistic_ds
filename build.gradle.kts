plugins {
    id("java")
    id("io.freefair.lombok") version "[8.12.2,)"
}

group = "com.rssoftware"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {

    implementation("com.redis:lettucemod:4.4.0+")
    implementation("org.apache.kafka:kafka-clients:4.3.1+")
    implementation("org.apache.cassandra:java-driver-core:+")
    implementation("org.apache.commons:commons-lang3:3.20.0+")

    implementation(platform("org.apache.logging.log4j:log4j-bom:2.26.1"))

    // Logging API
    implementation("org.apache.logging.log4j:log4j-api")

    // Logging implementation
    runtimeOnly("org.apache.logging.log4j:log4j-core")

    implementation("org.slf4j:slf4j-api:2.0.17+")
    runtimeOnly("org.apache.logging.log4j:log4j-slf4j2-impl")
//    implementation("org.apache.logging.log4j:log4j-slf4j2-impl:2.26.1+")
    testImplementation(platform("org.junit:junit-bom:6.0.0+"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")

    runtimeOnly("com.fasterxml.jackson.dataformat:jackson-dataformat-yaml")

//    implementation(("com.fasterxml.jackson.core:jackson-databind:+"))
    implementation("com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.22.1")
//    testImplementation("io.lettuce:lettuce-core:6.8.1.RELEASE+")


    val string = "[1.21.3,)"
    testImplementation("org.testcontainers:junit-jupiter:" +
            string
    )
    testImplementation("com.redis:testcontainers-redis:2.1.1+")

    testImplementation("io.github.ss-bhatt:testcontainers-valkey:1.0.0+")

//    testImplementation("com.redis:testcontainers-redis-enterprise:+")
}

tasks.test {
    useJUnitPlatform()
}