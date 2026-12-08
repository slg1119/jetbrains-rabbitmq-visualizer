plugins {
    kotlin("jvm") version "2.2.10"
    kotlin("plugin.serialization") version "2.2.10"
    id("org.jetbrains.intellij.platform") version "2.9.0"
}
group = "io.github.slg1119.rabbitmq"
version = "1.4.1"
repositories {
    mavenCentral()
    intellijPlatform { defaultRepositories() }
}
kotlin {
    jvmToolchain(21)
    // No DefaultImpls bridges: otherwise every default method of platform interfaces (ToolWindowFactory
    // getIcon/getAnchor/manage…) is compiled as an override and the verifier reports internal API usage.
    compilerOptions { jvmDefault.set(org.jetbrains.kotlin.gradle.dsl.JvmDefaultMode.NO_COMPATIBILITY) }
}
val dev by sourceSets.creating {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
}
dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.8.1")
    implementation("com.rabbitmq:amqp-client:5.38.0") { exclude(group = "org.slf4j") }
    intellijPlatform {
        val localIde = providers.gradleProperty("localIde").orNull
        if (localIde != null) local(localIde) else intellijIdeaCommunity("2025.2")
        pluginVerifier()
        testFramework(org.jetbrains.intellij.platform.gradle.TestFrameworkType.Platform)
    }
    testImplementation("org.junit.jupiter:junit-jupiter:5.12.2")
    testImplementation(dev.output)
    testImplementation("junit:junit:4.13.2")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.10.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testRuntimeOnly("org.junit.vintage:junit-vintage-engine:5.12.2")
    add(dev.implementationConfigurationName, "com.rabbitmq:amqp-client:5.38.0")
    add(dev.implementationConfigurationName, "org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")
    add(dev.implementationConfigurationName, "org.jetbrains.kotlinx:kotlinx-serialization-json:1.8.1")
}
intellijPlatform {
    pluginConfiguration { ideaVersion { sinceBuild = "252"; untilBuild = provider { null } } }
    // IntelliJ IDEA Community ends at 2025.2 (later releases are the unified IntelliJ IDEA), so
    // recommended() asks for a Community 2025.3 that does not exist. Verify against the build target.
    pluginVerification { ides { create(org.jetbrains.intellij.platform.gradle.IntelliJPlatformType.IntellijIdeaCommunity, "2025.2") } }
    // `./gradlew publishPlugin` uploads to JetBrains Marketplace. The token is never committed: CI passes the
    // PUBLISH_TOKEN repository secret (.github/workflows/publish.yml); locally export PUBLISH_TOKEN yourself.
    publishing { token = providers.environmentVariable("PUBLISH_TOKEN") }
}
// The IDE provides the Kotlin stdlib and JetBrains annotations, so the plugin ZIP bundles only kotlinx-serialization.
// (A per-dependency exclude does not reach kotlinx-serialization-json-jvm's stdlib; exclude it from the packaged classpath.)
configurations.runtimeClasspath {
    exclude(group = "org.jetbrains.kotlin", module = "kotlin-stdlib")
    exclude(group = "org.jetbrains", module = "annotations")
}
// The platform test framework needs the IDE's patched coroutines runtime.
configurations.testRuntimeClasspath {
    exclude(group = "org.jetbrains.kotlinx", module = "kotlinx-coroutines-core")
    exclude(group = "org.jetbrains.kotlinx", module = "kotlinx-coroutines-core-jvm")
}
tasks.test { useJUnitPlatform() }
// Dev only: `./gradlew runIde -PjcefDebugPort=9333` opens Chrome DevTools/CDP on the panel's JCEF browser.
tasks.named<JavaExec>("runIde") {
    providers.gradleProperty("jcefDebugPort").orNull?.let { jvmArgs("-Dide.browser.jcef.debug.port=$it") }
}
val buildUi by tasks.registering(Exec::class) {
    workingDir("ui")
    inputs.files("ui/src", "ui/bridge", "ui/index.html", "ui/build.mjs", "ui/package.json", "ui/package-lock.json")
    outputs.dir("ui/dist")
    commandLine("sh", "-c", "npm ci && node build.mjs")
}
tasks.processResources {
    dependsOn(buildUi)
    from("ui/dist") { into("webview") }
}
tasks.register<JavaExec>("runDevServer") {
    dependsOn(tasks.named(dev.classesTaskName), buildUi)
    classpath = dev.runtimeClasspath
    mainClass = "io.github.slg1119.rabbitmq.dev.DevServerKt"
}
