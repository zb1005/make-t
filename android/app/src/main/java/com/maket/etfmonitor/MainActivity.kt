package com.maket.etfmonitor

import android.Manifest
import android.annotation.SuppressLint
import android.content.pm.PackageManager
import android.graphics.Color
import android.os.Build
import android.os.Bundle
import android.webkit.WebChromeClient
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.Toast
import androidx.activity.OnBackPressedCallback
import androidx.appcompat.app.AppCompatActivity
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat

class MainActivity : AppCompatActivity() {

    private lateinit var webView: WebView
    private lateinit var storeDb: LocalStoreDb
    private lateinit var nativeBridge: NativeBridge
    private var lastBackPressedMs: Long = 0L

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        window.statusBarColor = Color.parseColor("#080D18")
        window.navigationBarColor = Color.parseColor("#080D18")

        storeDb = LocalStoreDb(applicationContext)
        webView = WebView(this).apply {
            setBackgroundColor(Color.parseColor("#080D18"))
            settings.apply {
                javaScriptEnabled = true
                domStorageEnabled = true
                databaseEnabled = true
                allowFileAccess = true
                allowContentAccess = true
                cacheMode = WebSettings.LOAD_DEFAULT
                mixedContentMode = WebSettings.MIXED_CONTENT_ALWAYS_ALLOW
                useWideViewPort = true
                loadWithOverviewMode = true
                textZoom = 100
            }
            webViewClient = WebViewClient()
            webChromeClient = WebChromeClient()
        }

        nativeBridge = NativeBridge(this, webView, storeDb)
        webView.addJavascriptInterface(nativeBridge, "NativeBridge")
        setContentView(webView)

        requestNotificationPermissionIfNeeded()

        onBackPressedDispatcher.addCallback(this, object : OnBackPressedCallback(true) {
            override fun handleOnBackPressed() {
                val now = System.currentTimeMillis()
                if (now - lastBackPressedMs < 2000L) {
                    finish()
                } else {
                    lastBackPressedMs = now
                    Toast.makeText(this@MainActivity, "再按一次退出 ETF监控终端", Toast.LENGTH_SHORT).show()
                }
            }
        })

        webView.loadUrl("file:///android_asset/www/index.html")
    }

    override fun onResume() {
        super.onResume()
        MonitorForegroundService.isAppInForeground = true
    }

    override fun onPause() {
        super.onPause()
        MonitorForegroundService.isAppInForeground = false
    }

    private fun requestNotificationPermissionIfNeeded() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            val granted = ContextCompat.checkSelfPermission(
                this,
                Manifest.permission.POST_NOTIFICATIONS
            ) == PackageManager.PERMISSION_GRANTED
            if (!granted) {
                ActivityCompat.requestPermissions(
                    this,
                    arrayOf(Manifest.permission.POST_NOTIFICATIONS),
                    1001
                )
            }
        }
    }

    override fun onDestroy() {
        MonitorForegroundService.isAppInForeground = false
        try {
            webView.removeJavascriptInterface("NativeBridge")
            webView.destroy()
        } catch (_: Throwable) {
        }
        nativeBridge.destroy()
        storeDb.close()
        super.onDestroy()
    }
}
