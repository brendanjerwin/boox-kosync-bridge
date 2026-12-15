plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
    jacoco
}

jacoco {
    toolVersion = "0.8.12"
}

val tagVersionName = System.getenv("GITHUB_REF_NAME")
    ?.takeIf { Regex("""^v\d+\.\d+\.\d+.*""").matches(it) }
    ?.removePrefix("v")

val computedVersionName = tagVersionName ?: "0.1.0"
val computedVersionCode = Regex("""^(\d+)\.(\d+)\.(\d+)""")
    .find(computedVersionName)
    ?.let { m ->
        val major = m.groupValues[1].toInt()
        val minor = m.groupValues[2].toInt()
        val patch = m.groupValues[3].toInt()
        major * 10_000 + minor * 100 + patch
    } ?: 100

val keystoreFilePath = System.getenv("KEYSTORE_FILE")?.takeIf { it.isNotBlank() }
val keystorePasswordEnv = System.getenv("KEYSTORE_PASSWORD")?.takeIf { it.isNotBlank() }
val keyAliasEnv = System.getenv("KEY_ALIAS")?.takeIf { it.isNotBlank() }
val keyPasswordEnv = System.getenv("KEY_PASSWORD")?.takeIf { it.isNotBlank() }
val hasReleaseSigning = keystoreFilePath != null &&
    file(keystoreFilePath).exists() &&
    keystorePasswordEnv != null &&
    keyAliasEnv != null &&
    keyPasswordEnv != null

android {
    namespace = "com.booxkosync.bridge"
    compileSdk = 34

    defaultConfig {
        applicationId = "com.booxkosync.bridge"
        minSdk = 26
        targetSdk = 33
        versionCode = computedVersionCode
        versionName = computedVersionName
    }

    signingConfigs {
        if (hasReleaseSigning) {
            create("release") {
                storeFile = file(keystoreFilePath!!)
                storePassword = keystorePasswordEnv!!
                keyAlias = keyAliasEnv!!
                keyPassword = keyPasswordEnv!!
            }
        }
    }

    buildTypes {
        release {
            isMinifyEnabled = false
            signingConfig = signingConfigs.findByName("release")
        }
        debug {
            applicationIdSuffix = ".debug"
            versionNameSuffix = "-debug"
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    kotlinOptions {
        jvmTarget = "17"
    }

    testOptions {
        unitTests.isReturnDefaultValues = true
        unitTests.isIncludeAndroidResources = true
        unitTests.all { testTask ->
            testTask.extensions.configure(org.gradle.testing.jacoco.plugins.JacocoTaskExtension::class.java) {
                isIncludeNoLocationClasses = true
                excludes = listOf("jdk.internal.*")
            }
            testTask.addTestListener(object : org.gradle.api.tasks.testing.TestListener {
                override fun beforeSuite(suite: org.gradle.api.tasks.testing.TestDescriptor) {}
                override fun beforeTest(testDescriptor: org.gradle.api.tasks.testing.TestDescriptor) {}
                override fun afterTest(
                    testDescriptor: org.gradle.api.tasks.testing.TestDescriptor,
                    result: org.gradle.api.tasks.testing.TestResult
                ) {}

                override fun afterSuite(
                    suite: org.gradle.api.tasks.testing.TestDescriptor,
                    result: org.gradle.api.tasks.testing.TestResult
                ) {
                    if (suite.parent == null) {
                        println(
                            "Unit test summary (${testTask.name}): ${result.testCount} executed, " +
                                "${result.successfulTestCount} passed, ${result.failedTestCount} failed, " +
                                "${result.skippedTestCount} skipped"
                        )
                        if (result.testCount == 0L) {
                            throw org.gradle.api.GradleException(
                                "Zero unit tests were executed by ${testTask.name}; refusing silent 0-test pass."
                            )
                        }
                    }
                }
            })
        }
    }

    packaging {
        resources {
            excludes += "/META-INF/{AL2.0,LGPL2.1}"
        }
    }
}

dependencies {
    implementation("androidx.core:core-ktx:1.13.1")
    implementation("androidx.appcompat:appcompat:1.7.0")
    implementation("androidx.work:work-runtime-ktx:2.9.1")
    implementation("com.squareup.okhttp3:okhttp:4.12.0")

    testImplementation("junit:junit:4.13.2")
    testImplementation("com.squareup.okhttp3:mockwebserver:4.12.0")
    testImplementation("org.json:json:20240303")
    testImplementation("org.robolectric:robolectric:4.13")
}

// Opt-in live verification harness against a self-hosted Grimmory instance.
// Never wired into check/testDebugUnitTest; invoke explicitly with local env files:
//   KOSYNC_CREDS_FILE=/path/to/kosync.env \
//   GRIMMORY_ACCOUNT_ENV_FILE=/path/to/account.env \
//   ./gradlew :app:runLiveGrimmoryHarness
tasks.register<JavaExec>("runLiveGrimmoryHarness") {
    group = "verification"
    description = "Runs LiveGrimmoryHarness against a live Grimmory instance using local env files."
    dependsOn("compileDebugUnitTestKotlin")
    mainClass.set("com.booxkosync.bridge.live.LiveGrimmoryHarness")
    classpath = files(
        layout.buildDirectory.dir("tmp/kotlin-classes/debugUnitTest"),
        layout.buildDirectory.dir("tmp/kotlin-classes/debug"),
        configurations.getByName("debugUnitTestRuntimeClasspath")
    )
}

tasks.register<JacocoReport>("jacocoTestReport") {
    group = "verification"
    description = "Generates JaCoCo XML and HTML unit-test coverage reports for debug."
    dependsOn("testDebugUnitTest")

    reports {
        xml.required.set(true)
        html.required.set(true)
    }

    val excludes = listOf(
        "**/R.class",
        "**/R$*.class",
        "**/BuildConfig.*",
        "**/Manifest*.*"
    )
    classDirectories.setFrom(
        files(
            fileTree(layout.buildDirectory.dir("tmp/kotlin-classes/debug")) { exclude(excludes) },
            fileTree(layout.buildDirectory.dir("intermediates/javac/debug/compileDebugJavaWithJavac/classes")) { exclude(excludes) }
        )
    )
    sourceDirectories.setFrom(files("src/main/java"))
    executionData.setFrom(
        fileTree(layout.buildDirectory) {
            include("jacoco/testDebugUnitTest.exec", "outputs/unit_test_code_coverage/debugUnitTest/testDebugUnitTest.exec")
        }
    )
}
