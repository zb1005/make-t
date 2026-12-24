package com.maket.etfmonitor

import android.Manifest
import android.app.Activity
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.media.AudioManager
import android.media.ToneGenerator
import android.os.Build
import android.os.VibrationEffect
import android.os.Vibrator
import android.os.VibratorManager
import android.speech.tts.TextToSpeech
import android.view.WindowManager
import android.webkit.JavascriptInterface
import android.webkit.WebView
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import org.json.JSONObject
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.net.HttpURLConnection
import java.net.URL
import java.nio.charset.Charset
import java.util.Locale
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPInputStream

/**
 * 原生能力桥接层：
 *  - 无跨域限制的异步原生 HTTP 抓取（纯本机流量、免 API 密钥）
 *  - 本地 SQLite 永久持久化留存
 *  - 原生提示音 + 中文 TTS 语音播报 + 系统通知栏提醒 + 震动 + 屏幕常亮 + 后台保活前台服务开关
 */
class NativeBridge(
    private val activity: Activity,
    private val webView: WebView,
    private val storeDb: LocalStoreDb,
) : TextToSpeech.OnInitListener {

    private val httpPool = Executors.newFixedThreadPool(6)
    private val dbPool = Executors.newSingleThreadExecutor()
    private val soundPool = Executors.newSingleThreadExecutor()
    private val notifyIdSeq = AtomicInteger(1000)

    @Volatile
    private var ttsReady = false
    private var tts: TextToSpeech? = null

    init {
        createNotificationChannel()
        try {
            tts = TextToSpeech(activity.applicationContext, this)
        } catch (_: Throwable) {
            tts = null
        }
    }

    override fun onInit(status: Int) {
        if (status == TextToSpeech.SUCCESS) {
            try {
                val res = tts?.setLanguage(Locale.CHINA)
                ttsReady = res != TextToSpeech.LANG_MISSING_DATA && res != TextToSpeech.LANG_NOT_SUPPORTED
                tts?.setSpeechRate(1.12f)
            } catch (_: Throwable) {
                ttsReady = false
            }
        }
    }

    private fun createNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val channel = NotificationChannel(
                CHANNEL_ID,
                "ETF盘中异动警报",
                NotificationManager.IMPORTANCE_HIGH
            ).apply {
                description = "急拉、急跌、放量滞涨、首次破均线与ORB突破实时提醒"
                enableVibration(true)
            }
            val nm = activity.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            nm.createNotificationChannel(channel)
        }
    }

    @JavascriptInterface
    fun isNativeApp(): Boolean = true

    @JavascriptInterface
    fun httpGetAsync(reqId: String, urlStr: String, referer: String, charsetName: String, timeoutMs: Int) {
        httpPool.execute {
            var ok = false
            var statusCode = 0
            var body = ""
            var errMsg = ""
            var conn: HttpURLConnection? = null
            try {
                val url = URL(urlStr)
                conn = (url.openConnection() as HttpURLConnection).apply {
                    requestMethod = "GET"
                    connectTimeout = if (timeoutMs > 0) timeoutMs else 7000
                    readTimeout = if (timeoutMs > 0) timeoutMs else 8000
                    instanceFollowRedirects = true
                    setRequestProperty(
                        "User-Agent",
                        "Mozilla/5.0 (Linux; Android 14; Mobile) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Mobile Safari/537.36"
                    )
                    setRequestProperty("Accept", "*/*")
                    setRequestProperty("Accept-Encoding", "gzip")
                    if (referer.isNotBlank()) {
                        setRequestProperty("Referer", referer)
                    }
                }
                statusCode = conn.responseCode
                val rawStream = if (statusCode in 200..299) conn.inputStream else conn.errorStream
                if (rawStream != null) {
                    val isGzip = conn.contentEncoding?.contains("gzip", ignoreCase = true) == true
                    val stream = if (isGzip) GZIPInputStream(BufferedInputStream(rawStream)) else BufferedInputStream(rawStream)
                    val baos = ByteArrayOutputStream()
                    val buf = ByteArray(8192)
                    stream.use { input ->
                        while (true) {
                            val read = input.read(buf)
                            if (read <= 0) break
                            baos.write(buf, 0, read)
                        }
                    }
                    val cs = try {
                        Charset.forName(if (charsetName.isBlank()) "UTF-8" else charsetName)
                    } catch (_: Throwable) {
                        Charsets.UTF_8
                    }
                    body = String(baos.toByteArray(), cs)
                }
                ok = statusCode in 200..299
                if (!ok && errMsg.isEmpty()) errMsg = "HTTP $statusCode"
            } catch (t: Throwable) {
                errMsg = "${t.javaClass.simpleName}: ${t.message ?: "请求失败"}"
            } finally {
                try { conn?.disconnect() } catch (_: Throwable) {}
            }

            val json = JSONObject()
                .put("ok", ok)
                .put("status", statusCode)
                .put("body", body)
                .put("error", errMsg)
                .toString()
                .replace("\u2028", "\\u2028")
                .replace("\u2029", "\\u2029")

            webView.post {
                webView.evaluateJavascript(
                    "window.__onNativeHttp && window.__onNativeHttp(${JSONObject.quote(reqId)}, $json);",
                    null
                )
            }
        }
    }

    @JavascriptInterface
    fun dbGet(key: String): String {
        return try { storeDb.get(key) } catch (_: Throwable) { "" }
    }

    @JavascriptInterface
    fun dbSet(key: String, value: String) {
        dbPool.execute {
            try { storeDb.set(key, value) } catch (_: Throwable) {}
        }
    }

    @JavascriptInterface
    fun startBgMonitor(): Boolean {
        return try {
            val intent = Intent(activity.applicationContext, MonitorForegroundService::class.java).apply {
                action = MonitorForegroundService.ACTION_START
            }
            ContextCompat.startForegroundService(activity.applicationContext, intent)
            true
        } catch (_: Throwable) {
            false
        }
    }

    @JavascriptInterface
    fun stopBgMonitor(): Boolean {
        return try {
            val intent = Intent(activity.applicationContext, MonitorForegroundService::class.java).apply {
                action = MonitorForegroundService.ACTION_STOP
            }
            activity.applicationContext.stopService(intent)
            true
        } catch (_: Throwable) {
            false
        }
    }

    @JavascriptInterface
    fun isBgMonitorRunning(): Boolean = MonitorForegroundService.isRunning

    @JavascriptInterface
    fun playAlertTone(kind: String) {
        soundPool.execute {
            var tg: ToneGenerator? = null
            try {
                tg = ToneGenerator(AudioManager.STREAM_MUSIC, 95)
                if (kind.equals("SURGE", ignoreCase = true)) {
                    tg.startTone(ToneGenerator.TONE_DTMF_7, 110)
                    Thread.sleep(150)
                    tg.startTone(ToneGenerator.TONE_DTMF_9, 110)
                    Thread.sleep(150)
                    tg.startTone(ToneGenerator.TONE_PROP_ACK, 200)
                    Thread.sleep(240)
                } else {
                    tg.startTone(ToneGenerator.TONE_PROP_BEEP2, 220)
                    Thread.sleep(260)
                }
            } catch (_: Throwable) {
            } finally {
                try { tg?.release() } catch (_: Throwable) {}
            }
        }
    }

    @JavascriptInterface
    fun speak(text: String) {
        if (text.isBlank()) return
        try {
            if (ttsReady) {
                tts?.speak(text, TextToSpeech.QUEUE_FLUSH, null, "etf_${System.currentTimeMillis()}")
            }
        } catch (_: Throwable) {}
    }

    @JavascriptInterface
    fun vibrate(durationMs: Long) {
        val ms = durationMs.coerceIn(40L, 1000L)
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                val vm = activity.getSystemService(Context.VIBRATOR_MANAGER_SERVICE) as VibratorManager
                vm.defaultVibrator.vibrate(VibrationEffect.createOneShot(ms, VibrationEffect.DEFAULT_AMPLITUDE))
            } else {
                @Suppress("DEPRECATION")
                val v = activity.getSystemService(Context.VIBRATOR_SERVICE) as Vibrator
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                    v.vibrate(VibrationEffect.createOneShot(ms, VibrationEffect.DEFAULT_AMPLITUDE))
                } else {
                    @Suppress("DEPRECATION")
                    v.vibrate(ms)
                }
            }
        } catch (_: Throwable) {}
    }

    @JavascriptInterface
    fun notifyAlert(title: String, body: String) {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                val granted = ContextCompat.checkSelfPermission(
                    activity, Manifest.permission.POST_NOTIFICATIONS
                ) == PackageManager.PERMISSION_GRANTED
                if (!granted) return
            }
            val intent = Intent(activity, MainActivity::class.java).apply {
                flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
            }
            val pi = PendingIntent.getActivity(
                activity, 0, intent, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
            )
            val notification = NotificationCompat.Builder(activity, CHANNEL_ID)
                .setSmallIcon(R.drawable.ic_launcher)
                .setContentTitle(title)
                .setContentText(body)
                .setStyle(NotificationCompat.BigTextStyle().bigText(body))
                .setPriority(NotificationCompat.PRIORITY_HIGH)
                .setAutoCancel(true)
                .setContentIntent(pi)
                .build()
            val nm = activity.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            nm.notify(notifyIdSeq.incrementAndGet(), notification)
        } catch (_: Throwable) {}
    }

    @JavascriptInterface
    fun setKeepScreenOn(enable: Boolean) {
        activity.runOnUiThread {
            if (enable) activity.window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
            else activity.window.clearFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
        }
    }

    fun destroy() {
        try { tts?.stop(); tts?.shutdown() } catch (_: Throwable) {}
        httpPool.shutdownNow()
        soundPool.shutdownNow()
        dbPool.shutdown()
    }

    companion object {
        private const val CHANNEL_ID = "etf_radar_alerts"
    }
}
