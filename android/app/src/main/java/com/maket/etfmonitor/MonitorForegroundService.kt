package com.maket.etfmonitor

import android.Manifest
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.content.pm.ServiceInfo
import android.media.AudioManager
import android.media.ToneGenerator
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import android.os.VibrationEffect
import android.os.Vibrator
import android.os.VibratorManager
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import org.json.JSONArray
import org.json.JSONObject
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.net.HttpURLConnection
import java.net.URL
import java.nio.charset.Charset
import java.util.Calendar
import java.util.TimeZone
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPInputStream

/**
 * 安卓前台保活盯盘服务（息屏 / 切去券商下单也能 3 秒级监控急拉、急跌与做T目标价并响铃震动）
 * - App 处于前台时静默同步数据不重复响铃；切入后台或息屏后自动接管原生提示音 + 通知栏 + 震动
 * - 非交易时段自动降频至 60 秒省电；用户可一键关闭释放资源
 */
class MonitorForegroundService : Service() {

    private lateinit var storeDb: LocalStoreDb
    private var scheduler: ScheduledExecutorService? = null
    private var wakeLock: PowerManager.WakeLock? = null
    private val notifySeq = AtomicInteger(3000)

    // 每只 ETF 近 3 分钟滚动价格缓冲 (timestampMs, price)
    private val priceHistory = ConcurrentHashMap<String, ArrayDeque<Pair<Long, Double>>>()
    // 防刷屏冷却表: key -> lastAlertMs
    private val cooldownMap = ConcurrentHashMap<String, Long>()

    override fun onCreate() {
        super.onCreate()
        storeDb = LocalStoreDb(applicationContext)
        ensureChannels()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_STOP) {
            stopSelf()
            return START_NOT_STICKY
        }

        val notif = buildOngoingNotification("盘中后台盯盘已开启 · 息屏急拉自动响铃")
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(ONGOING_NOTIF_ID, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
        } else {
            startForeground(ONGOING_NOTIF_ID, notif)
        }

        acquireWakeLock()
        isRunning = true

        if (scheduler == null || scheduler!!.isShutdown) {
            scheduler = Executors.newSingleThreadScheduledExecutor()
            scheduler?.schedule(Runnable { loopTick() }, 1, TimeUnit.SECONDS)
        }
        return START_STICKY
    }

    private fun loopTick() {
        if (!isRunning) return
        var nextDelaySec = 3L
        try {
            val inSession = isInTradingSession()
            if (!inSession) {
                nextDelaySec = 45L
            } else {
                scanOnce()
                nextDelaySec = 3L
            }
        } catch (_: Throwable) {
            nextDelaySec = 6L
        }
        if (isRunning && scheduler != null && !scheduler!!.isShutdown) {
            scheduler?.schedule(Runnable { loopTick() }, nextDelaySec, TimeUnit.SECONDS)
        }
    }

    private fun isInTradingSession(): Boolean {
        val cal = Calendar.getInstance(TimeZone.getTimeZone("Asia/Shanghai"))
        val dow = cal.get(Calendar.DAY_OF_WEEK)
        if (dow == Calendar.SATURDAY || dow == Calendar.SUNDAY) return false
        val mins = cal.get(Calendar.HOUR_OF_DAY) * 60 + cal.get(Calendar.MINUTE)
        return (mins in 570..692) || (mins in 780..902)
    }

    private fun scanOnce() {
        val codes = loadWatchlist()
        if (codes.isEmpty()) return
        val cfg = loadCfg()
        val soundPref = loadSoundPref()
        val tJournal = loadTJournal()
        val todayStr = currentBeijingDate()

        val syms = codes.map { c -> (if (c.startsWith("5") || c.startsWith("6")) "sh" else "sz") + c }
        val raw = httpGet("https://qt.gtimg.cn/q=${syms.joinToString(",")}", "https://gu.qq.com/", "GBK")
        if (raw.isBlank()) return

        val nowMs = System.currentTimeMillis()
        val surgePct = cfg.optDouble("surge", 0.65)
        val dropPct = cfg.optDouble("drop", 0.65)
        val coolMs = (cfg.optInt("cool", 8).coerceAtLeast(1)) * 60_000L
        val soundOn = soundPref.optBoolean("on", true)
        val surgeOnly = soundPref.optString("scope", "all") == "surge_only"

        for (line in raw.split(";")) {
            val eq = line.indexOf('=')
            if (eq == -1) continue
            val body = line.substring(eq + 1).trim().trim('"')
            if (body.isEmpty()) continue
            val f = body.split("~")
            if (f.size < 35) continue
            val name = f[1]
            val code = f[2]
            val price = f[3].toDoubleOrNull() ?: 0.0
            val prevClose = f[4].toDoubleOrNull() ?: 0.0
            if (price <= 0.0 || prevClose <= 0.0) continue
            val pctChg = (price - prevClose) / prevClose * 100.0

            val dq = priceHistory.getOrPut(code) { ArrayDeque() }
            dq.addLast(nowMs to price)
            while (dq.size > 120 || (dq.isNotEmpty() && nowMs - dq.first().first > 210_000L)) {
                dq.removeFirst()
            }

            // 前台可见时，交给 WebView 完整引擎播报，避免重复响铃
            if (isAppInForeground) continue

            // 1) 检查 0.5成 做 T 记账目标价 / 防守价
            val tObj = tJournal.optJSONObject(code)
            if (tObj != null && tObj.optString("date") == todayStr) {
                val side = tObj.optString("side", "SELL")
                val targetPx = tObj.optDouble("targetPx", 0.0)
                val stopPx = tObj.optDouble("stopPx", 0.0)
                val hitTarget = targetPx > 0 && ((side == "SELL" && price <= targetPx) || (side == "BUY" && price >= targetPx))
                val hitStop = stopPx > 0 && ((side == "SELL" && price >= stopPx) || (side == "BUY" && price <= stopPx))

                if (hitTarget && canNotify("T_TGT_$code", nowMs, 300_000L)) {
                    val act = if (side == "SELL") "已跌至目标接回价 %.3f，可接回0.5成".format(targetPx)
                    else "已涨至目标止盈价 %.3f，可卖出0.5成".format(targetPx)
                    fireAlert("🎯 做T目标到位 · $name", "$act（现价 ${"%.3f".format(price)}）", isSurge = true, ring = soundOn)
                } else if (hitStop && canNotify("T_STP_$code", nowMs, 300_000L)) {
                    fireAlert("🛑 做T防守提醒 · $name", "已触及0.55%防守线 %.3f（现价 %.3f）".format(stopPx, price), isSurge = false, ring = soundOn)
                }
            }

            // 2) 检查 3 分钟内急拉 / 急跌脉冲（至少积累 25 秒样本）
            if (dq.size >= 4 && nowMs - dq.first().first >= 25_000L) {
                val refPrice = dq.first().second
                if (refPrice > 0.0) {
                    val ret3m = (price - refPrice) / refPrice * 100.0
                    if (ret3m >= surgePct && canNotify("SURGE_$code", nowMs, coolMs)) {
                        val msg = "3分钟急拉 %+.2f%% · 现价 %.3f (%+.2f%%)，注意观察高抛0.5成".format(ret3m, price, pctChg)
                        fireAlert("⚡急拉 · $name ($code)", msg, isSurge = true, ring = soundOn)
                    } else if (ret3m <= -dropPct && canNotify("DROP_$code", nowMs, coolMs)) {
                        val msg = "3分钟急跌 %+.2f%% · 现价 %.3f (%+.2f%%)，禁接飞刀等企稳".format(ret3m, price, pctChg)
                        fireAlert("🔻急跌 · $name ($code)", msg, isSurge = false, ring = soundOn && !surgeOnly)
                    }
                }
            }
        }
    }

    private fun canNotify(key: String, nowMs: Long, coolMs: Long): Boolean {
        val last = cooldownMap[key] ?: 0L
        if (nowMs - last < coolMs) return false
        cooldownMap[key] = nowMs
        return true
    }

    private fun fireAlert(title: String, body: String, isSurge: Boolean, ring: Boolean) {
        if (ring) {
            playTone(isSurge)
            vibrate(280L)
        }
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                val ok = ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED
                if (!ok) return
            }
            val intent = Intent(this, MainActivity::class.java).apply {
                flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
            }
            val pi = PendingIntent.getActivity(this, 0, intent, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)
            val n = NotificationCompat.Builder(this, ALERT_CHANNEL_ID)
                .setSmallIcon(R.drawable.ic_launcher)
                .setContentTitle(title)
                .setContentText(body)
                .setStyle(NotificationCompat.BigTextStyle().bigText(body))
                .setPriority(NotificationCompat.PRIORITY_HIGH)
                .setAutoCancel(true)
                .setContentIntent(pi)
                .build()
            val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            nm.notify(notifySeq.incrementAndGet(), n)
        } catch (_: Throwable) {
        }
    }

    private fun playTone(isSurge: Boolean) {
        var tg: ToneGenerator? = null
        try {
            tg = ToneGenerator(AudioManager.STREAM_MUSIC, 95)
            if (isSurge) {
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

    private fun vibrate(ms: Long) {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                val vm = getSystemService(Context.VIBRATOR_MANAGER_SERVICE) as VibratorManager
                vm.defaultVibrator.vibrate(VibrationEffect.createOneShot(ms, VibrationEffect.DEFAULT_AMPLITUDE))
            } else {
                @Suppress("DEPRECATION")
                val v = getSystemService(Context.VIBRATOR_SERVICE) as Vibrator
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                    v.vibrate(VibrationEffect.createOneShot(ms, VibrationEffect.DEFAULT_AMPLITUDE))
                } else {
                    @Suppress("DEPRECATION")
                    v.vibrate(ms)
                }
            }
        } catch (_: Throwable) {
        }
    }

    private fun loadWatchlist(): List<String> {
        val raw = storeDb.get("m_watchlist_v1")
        if (raw.isBlank()) return listOf("159558", "159530", "562500", "588000", "510300")
        return try {
            val arr = JSONArray(raw)
            (0 until arr.length()).mapNotNull { i ->
                arr.optString(i).filter { it.isDigit() }.take(6).takeIf { it.length == 6 }
            }
        } catch (_: Throwable) {
            listOf("159558", "159530", "562500")
        }
    }

    private fun loadCfg(): JSONObject {
        val raw = storeDb.get("m_radar_cfg_v1")
        return try { if (raw.isNotBlank()) JSONObject(raw) else JSONObject() } catch (_: Throwable) { JSONObject() }
    }

    private fun loadSoundPref(): JSONObject {
        val raw = storeDb.get("m_sound_pref_v1")
        return try { if (raw.isNotBlank()) JSONObject(raw) else JSONObject() } catch (_: Throwable) { JSONObject() }
    }

    private fun loadTJournal(): JSONObject {
        val raw = storeDb.get("m_t_journal_v1")
        return try { if (raw.isNotBlank()) JSONObject(raw) else JSONObject() } catch (_: Throwable) { JSONObject() }
    }

    private fun currentBeijingDate(): String {
        val cal = Calendar.getInstance(TimeZone.getTimeZone("Asia/Shanghai"))
        return "%04d-%02d-%02d".format(cal.get(Calendar.YEAR), cal.get(Calendar.MONTH) + 1, cal.get(Calendar.DAY_OF_MONTH))
    }

    private fun httpGet(urlStr: String, referer: String, charsetName: String): String {
        var conn: HttpURLConnection? = null
        return try {
            conn = (URL(urlStr).openConnection() as HttpURLConnection).apply {
                requestMethod = "GET"
                connectTimeout = 5000
                readTimeout = 6000
                setRequestProperty("User-Agent", "Mozilla/5.0 (Linux; Android 14)")
                setRequestProperty("Accept-Encoding", "gzip")
                if (referer.isNotBlank()) setRequestProperty("Referer", referer)
            }
            if (conn.responseCode !in 200..299) return ""
            val isGzip = conn.contentEncoding?.contains("gzip", ignoreCase = true) == true
            val stream = if (isGzip) GZIPInputStream(BufferedInputStream(conn.inputStream)) else BufferedInputStream(conn.inputStream)
            val baos = ByteArrayOutputStream()
            val buf = ByteArray(4096)
            stream.use { input ->
                while (true) {
                    val r = input.read(buf)
                    if (r <= 0) break
                    baos.write(buf, 0, r)
                }
            }
            String(baos.toByteArray(), Charset.forName(charsetName))
        } catch (_: Throwable) {
            ""
        } finally {
            try { conn?.disconnect() } catch (_: Throwable) {}
        }
    }

    private fun ensureChannels() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            val ongoing = NotificationChannel(ONGOING_CHANNEL_ID, "盘中后台保活盯盘", NotificationManager.IMPORTANCE_LOW).apply {
                description = "保持盘中后台 3 秒级急拉监控不被系统休眠"
                setShowBadge(false)
            }
            val alert = NotificationChannel(ALERT_CHANNEL_ID, "ETF盘中异动警报", NotificationManager.IMPORTANCE_HIGH).apply {
                description = "急拉、急跌与做T目标价提醒"
                enableVibration(true)
            }
            nm.createNotificationChannel(ongoing)
            nm.createNotificationChannel(alert)
        }
    }

    private fun buildOngoingNotification(text: String): Notification {
        val openIntent = Intent(this, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
        }
        val pi = PendingIntent.getActivity(this, 0, openIntent, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)

        val stopIntent = Intent(this, MonitorForegroundService::class.java).apply { action = ACTION_STOP }
        val stopPi = PendingIntent.getService(this, 1, stopIntent, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)

        return NotificationCompat.Builder(this, ONGOING_CHANNEL_ID)
            .setSmallIcon(R.drawable.ic_launcher)
            .setContentTitle("ETF监控终端 · 后台盯盘中")
            .setContentText(text)
            .setOngoing(true)
            .setPriority(NotificationCompat.PRIORITY_LOW)
            .setContentIntent(pi)
            .addAction(0, "停止盯盘", stopPi)
            .build()
    }

    private fun acquireWakeLock() {
        try {
            if (wakeLock == null) {
                val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
                wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "ETFMonitor::BgRadarWakeLock")
            }
            if (wakeLock?.isHeld == false) {
                // 最长 6 小时自动释放，覆盖完整交易日防耗电
                wakeLock?.acquire(6 * 60 * 60 * 1000L)
            }
        } catch (_: Throwable) {
        }
    }

    override fun onDestroy() {
        isRunning = false
        try { scheduler?.shutdownNow() } catch (_: Throwable) {}
        scheduler = null
        try { if (wakeLock?.isHeld == true) wakeLock?.release() } catch (_: Throwable) {}
        wakeLock = null
        try { storeDb.close() } catch (_: Throwable) {}
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    companion object {
        const val ACTION_START = "com.maket.etfmonitor.ACTION_START_BG"
        const val ACTION_STOP = "com.maket.etfmonitor.ACTION_STOP_BG"
        private const val ONGOING_CHANNEL_ID = "etf_bg_monitor_ongoing"
        private const val ALERT_CHANNEL_ID = "etf_radar_alerts"
        private const val ONGOING_NOTIF_ID = 2001

        @Volatile
        var isRunning: Boolean = false

        @Volatile
        var isAppInForeground: Boolean = true
    }
}
