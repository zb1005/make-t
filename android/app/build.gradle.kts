plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
}

val ciRunNumber = System.getenv("GITHUB_RUN_NUMBER")?.toIntOrNull() ?: 1
val ksPath = System.getenv("ANDROID_KEYSTORE_PATH") ?: ""
val ksPassword = System.getenv("ANDROID_KEYSTORE_PASSWORD") ?: ""
val ksAlias = System.getenv("ANDROID_KEY_ALIAS") ?: ""
val ksKeyPassword = System.getenv("ANDROID_KEY_PASSWORD").takeUnless { it.isNullOrBlank() } ?: ksPassword
val hasReleaseKeystore = ksPath.isNotBlank() && file(ksPath).exists() && ksPassword.isNotBlank() && ksAlias.isNotBlank()

android {
    namespace = "com.maket.etfmonitor"
    compileSdk = 34

    defaultConfig {
        applicationId = "com.maket.etfmonitor"
        minSdk = 24
        targetSdk = 34
        versionCode = ciRunNumber
        versionName = "1.0.$ciRunNumber"
    }

    signingConfigs {
        if (hasReleaseKeystore) {
            create("release") {
                storeFile = file(ksPath)
                storePassword = ksPassword
                keyAlias = ksAlias
                keyPassword = ksKeyPassword
            }
        }
    }

    buildTypes {
        release {
            isMinifyEnabled = false
            if (hasReleaseKeystore) {
                signingConfig = signingConfigs.getByName("release")
            }
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    kotlinOptions {
        jvmTarget = "17"
    }
}

dependencies {
    implementation("androidx.core:core-ktx:1.13.1")
    implementation("androidx.appcompat:appcompat:1.7.0")
}
