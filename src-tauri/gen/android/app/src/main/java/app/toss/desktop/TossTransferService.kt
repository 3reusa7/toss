package app.toss.desktop

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.ContentResolver
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.media.MediaScannerConnection
import android.net.Uri
import android.net.wifi.WifiManager
import android.os.Build
import android.os.Environment
import android.os.IBinder
import android.os.ParcelFileDescriptor
import android.os.PowerManager
import androidx.core.app.NotificationCompat
import java.io.File

/**
 * Keeps Toss v2 Turbo transfers alive when the screen locks or the user switches apps:
 * - ForegroundService (`foregroundServiceType="dataSync"`) with persistent progress + Stop button
 * - `PowerManager.PARTIAL_WAKE_LOCK`
 * - `WifiManager.MulticastLock` (mandatory for Android mDNS PC <-> Phone LAN discovery)
 * - `WifiManager.WifiLock` (`WIFI_MODE_FULL_LOW_LATENCY` / `WIFI_MODE_FULL_HIGH_PERF`)
 * - Public `/Download/Toss/<folder>` output + `MediaScannerConnection.scanFile()`
 * - Zero-copy outgoing reads via detached Android file descriptors
 */
class TossTransferService : Service() {

    private var wakeLock: PowerManager.WakeLock? = null
    private var multicastLock: WifiManager.MulticastLock? = null
    private var wifiLock: WifiManager.WifiLock? = null

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        ensureNotificationChannel()
        acquireTransferLocks()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_STOP -> {
                onStopRequested?.invoke()
                releaseTransferLocks()
                stopForeground(STOP_FOREGROUND_REMOVE)
                stopSelf()
                return START_NOT_STICKY
            }
            ACTION_UPDATE -> {
                val title = intent.getStringExtra(EXTRA_TITLE) ?: "Toss"
                val text = intent.getStringExtra(EXTRA_TEXT) ?: "Transferring..."
                val percent = intent.getIntExtra(EXTRA_PERCENT, -1)
                val mgr = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
                mgr.notify(NOTIFICATION_ID, buildNotification(title, text, percent))
            }
            else -> {
                val title = intent?.getStringExtra(EXTRA_TITLE) ?: "Toss"
                val text = intent?.getStringExtra(EXTRA_TEXT) ?: "Transfer active"
                val notification = buildNotification(title, text, -1)
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    startForeground(
                        NOTIFICATION_ID,
                        notification,
                        ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC,
                    )
                } else {
                    startForeground(NOTIFICATION_ID, notification)
                }
            }
        }
        return START_STICKY
    }

    override fun onDestroy() {
        releaseTransferLocks()
        super.onDestroy()
    }

    private fun acquireTransferLocks() {
        val power = getSystemService(Context.POWER_SERVICE) as PowerManager
        if (wakeLock == null) {
            wakeLock = power.newWakeLock(
                PowerManager.PARTIAL_WAKE_LOCK,
                "Toss::TransferWakeLock",
            ).apply {
                setReferenceCounted(false)
                acquire(MAX_LOCK_MS)
            }
        }

        val wifi = applicationContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
        if (multicastLock == null) {
            multicastLock = wifi.createMulticastLock("Toss::MdnsMulticastLock").apply {
                setReferenceCounted(false)
                acquire()
            }
        }
        if (wifiLock == null) {
            val mode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                WifiManager.WIFI_MODE_FULL_LOW_LATENCY
            } else {
                @Suppress("DEPRECATION")
                WifiManager.WIFI_MODE_FULL_HIGH_PERF
            }
            wifiLock = wifi.createWifiLock(mode, "Toss::HighPerfWifiLock").apply {
                setReferenceCounted(false)
                acquire()
            }
        }
    }

    private fun releaseTransferLocks() {
        runCatching { wakeLock?.let { if (it.isHeld) it.release() } }
        wakeLock = null
        runCatching { multicastLock?.let { if (it.isHeld) it.release() } }
        multicastLock = null
        runCatching { wifiLock?.let { if (it.isHeld) it.release() } }
        wifiLock = null
    }

    private fun ensureNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val channel = NotificationChannel(
                CHANNEL_ID,
                "Toss Transfers",
                NotificationManager.IMPORTANCE_LOW,
            ).apply {
                description = "Active P2P file transfers"
                setShowBadge(false)
            }
            val mgr = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            mgr.createNotificationChannel(channel)
        }
    }

    private fun buildNotification(title: String, text: String, percent: Int): Notification {
        val stopIntent = Intent(this, TossTransferService::class.java).apply {
            action = ACTION_STOP
        }
        val stopPending = PendingIntent.getService(
            this,
            100,
            stopIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )

        val openIntent = Intent(this, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_SINGLE_TOP or Intent.FLAG_ACTIVITY_CLEAR_TOP
        }
        val openPending = PendingIntent.getActivity(
            this,
            101,
            openIntent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )

        val builder = NotificationCompat.Builder(this, CHANNEL_ID)
            .setContentTitle(title)
            .setContentText(text)
            .setSmallIcon(android.R.drawable.stat_sys_upload_done)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setContentIntent(openPending)
            .addAction(android.R.drawable.ic_menu_close_clear_cancel, "Stop", stopPending)

        if (percent in 0..100) {
            builder.setProgress(100, percent, false)
        } else {
            builder.setProgress(100, 0, true)
        }
        return builder.build()
    }

    companion object {
        private const val CHANNEL_ID = "toss_transfer_channel"
        private const val NOTIFICATION_ID = 7055
        private const val MAX_LOCK_MS = 6L * 60L * 60L * 1000L

        const val ACTION_START = "app.toss.desktop.ACTION_START"
        const val ACTION_UPDATE = "app.toss.desktop.ACTION_UPDATE"
        const val ACTION_STOP = "app.toss.desktop.ACTION_STOP"

        const val EXTRA_TITLE = "title"
        const val EXTRA_TEXT = "text"
        const val EXTRA_PERCENT = "percent"

        @Volatile
        var onStopRequested: (() -> Unit)? = null

        fun start(context: Context, title: String, text: String) {
            val intent = Intent(context, TossTransferService::class.java).apply {
                action = ACTION_START
                putExtra(EXTRA_TITLE, title)
                putExtra(EXTRA_TEXT, text)
            }
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }

        fun updateProgress(context: Context, title: String, text: String, percent: Int) {
            val intent = Intent(context, TossTransferService::class.java).apply {
                action = ACTION_UPDATE
                putExtra(EXTRA_TITLE, title)
                putExtra(EXTRA_TEXT, text)
                putExtra(EXTRA_PERCENT, percent)
            }
            context.startService(intent)
        }

        fun stop(context: Context) {
            val intent = Intent(context, TossTransferService::class.java).apply {
                action = ACTION_STOP
            }
            context.startService(intent)
        }

        fun publicTossDownloadDir(subFolder: String? = null): File {
            val base = Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS)
            val root = File(base, "Toss")
            val target = if (!subFolder.isNullOrBlank()) File(root, subFolder) else root
            if (!target.exists()) target.mkdirs()
            return target
        }

        fun scanReceivedFile(context: Context, absolutePath: String) {
            MediaScannerConnection.scanFile(
                context.applicationContext,
                arrayOf(absolutePath),
                null,
                null,
            )
        }

        fun openContentFd(resolver: ContentResolver, uri: Uri): Int? {
            val pfd: ParcelFileDescriptor = resolver.openFileDescriptor(uri, "r") ?: return null
            return pfd.detachFd()
        }
    }
}
