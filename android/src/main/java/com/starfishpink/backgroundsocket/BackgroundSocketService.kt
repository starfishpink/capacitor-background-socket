package com.starfishpink.backgroundsocket

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.Service
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import androidx.core.app.NotificationCompat
import com.getcapacitor.JSObject
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import java.util.ArrayDeque
import java.util.concurrent.TimeUnit
import kotlin.math.min
import kotlin.math.pow
import kotlin.random.Random

/**
 * Owns the WebSocket, the reconnect backoff and the offline queue in a
 * foreground service, so the connection keeps running while the WebView (and
 * its JS timers) are frozen in the background.
 *
 * The state machine mirrors the TypeScript SocketEngine (src/engine.ts):
 * closed -> connecting -> open -> reconnecting -> open | closed(give-up).
 */
class BackgroundSocketService : Service() {

    private val main = Handler(Looper.getMainLooper())
    private var client: OkHttpClient? = null
    private var socket: WebSocket? = null
    private var state: String = "closed"
    private var attempts: Int = 0
    private var connectedAt: Long? = null
    private var wanted: Boolean = false
    private var messageCounter: Long = 0
    private val queue = ArrayDeque<String>()
    private var retryRunnable: Runnable? = null

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        SocketBridge.service = this
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_DISCONNECT -> {
                disconnectFromClient()
                return START_NOT_STICKY
            }
            else -> {
                val config = SocketBridge.config
                if (config == null) {
                    stopSelf()
                    return START_NOT_STICKY
                }
                startAsForeground(config)
                connectInternal(config)
            }
        }
        return START_STICKY
    }

    override fun onDestroy() {
        if (SocketBridge.service === this) SocketBridge.service = null
        retryRunnable?.let { main.removeCallbacks(it) }
        retryRunnable = null
        socket?.cancel()
        socket = null
        client?.dispatcher?.executorService?.shutdown()
        client = null
        super.onDestroy()
    }

    // --- Public surface used by the plugin on the main thread -----------------

    fun sendFromClient(data: String, queueIfOffline: Boolean): JSObject {
        val open = socket
        if (state == "open" && open != null) {
            val ok = open.send(data)
            if (ok) return sendResult(sent = true, queued = false, dropped = false)
        }
        if (!queueIfOffline) return sendResult(sent = false, queued = false, dropped = false)
        val max = SocketBridge.config?.maxQueueSize ?: 200
        if (max <= 0) return sendResult(sent = false, queued = false, dropped = true)
        var dropped = false
        synchronized(queue) {
            if (queue.size >= max) {
                queue.poll()
                dropped = true
            }
            queue.add(data)
        }
        return sendResult(sent = false, queued = true, dropped = dropped)
    }

    fun statusFromClient(): JSObject = JSObject()
        .put("state", state)
        .put("queued", queue.size)
        .put("url", SocketBridge.config?.url)
        .put("connectedAt", connectedAt)
        .put("attempts", attempts)
        .put("native", true)

    fun disconnectFromClient() {
        wanted = false
        retryRunnable?.let { main.removeCallbacks(it) }
        retryRunnable = null
        val current = socket
        socket = null
        connectedAt = null
        attempts = 0
        state = "closed"
        current?.close(1000, "client disconnect")
        emitState("closed", "client", attempts, detail = null, nextRetryMs = null)
        @Suppress("DEPRECATION")
        stopForeground(true)
        stopSelf()
    }

    // --- Connection lifecycle -------------------------------------------------

    private fun connectInternal(config: SocketConfig) {
        if (state == "connecting" || state == "open" || state == "reconnecting") return
        wanted = true
        attempts = 0
        openSocket(config, reason = "connect")
    }

    private fun openSocket(config: SocketConfig, reason: String) {
        if (!wanted) return
        state = if (reason == "connect") "connecting" else "reconnecting"
        emitState(state, reason, attempts, detail = null, nextRetryMs = null)

        val builder = OkHttpClient.Builder()
        if (config.heartbeatIntervalMs > 0) {
            builder.pingInterval(config.heartbeatIntervalMs, TimeUnit.MILLISECONDS)
        }
        client = builder.build()

        val requestBuilder = Request.Builder().url(config.url)
        for ((name, value) in config.headers) requestBuilder.header(name, value)
        if (config.protocols.isNotEmpty()) {
            requestBuilder.addHeader("Sec-WebSocket-Protocol", config.protocols.joinToString(","))
        }

        socket = client!!.newWebSocket(requestBuilder.build(), object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                onSocketOpen(webSocket)
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                messageCounter += 1
                SocketBridge.emit(
                    "message",
                    JSObject()
                        .put("id", "m$messageCounter")
                        .put("data", text)
                        .put("receivedAt", System.currentTimeMillis())
                )
            }

            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                webSocket.close(1000, null)
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                if (socket === webSocket) handleDown(reason.ifEmpty { "closed" }, code, config)
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                if (socket === webSocket) handleDown(t.message ?: "failure", null, config)
            }
        })
    }

    private fun onSocketOpen(webSocket: WebSocket) {
        if (socket !== webSocket) return
        connectedAt = System.currentTimeMillis()
        attempts = 0
        state = "open"
        emitState("open", "open", 0, detail = null, nextRetryMs = null)
        flushQueue(webSocket)
    }

    private fun flushQueue(webSocket: WebSocket) {
        while (socket === webSocket) {
            val next = synchronized(queue) { if (queue.isEmpty()) null else queue.peek() } ?: return
            if (!webSocket.send(next)) return
            synchronized(queue) { if (queue.peek() === next) queue.poll() }
        }
    }

    private fun handleDown(detail: String, code: Int?, config: SocketConfig) {
        socket = null
        connectedAt = null
        val text = if (code != null) "$detail (code $code)" else detail
        if (!wanted) {
            state = "closed"
            emitState("closed", "client", attempts, text, null)
            return
        }
        val reconnect = config.reconnect
        if (!reconnect.enabled) {
            state = "closed"
            emitState("closed", "closed", attempts, text, null)
            return
        }
        if (reconnect.maxAttempts > 0 && attempts >= reconnect.maxAttempts) {
            wanted = false
            state = "closed"
            emitState("closed", "give-up", attempts, text, null)
            return
        }
        attempts += 1
        val delay = backoffDelay(reconnect, attempts)
        state = "reconnecting"
        emitState("reconnecting", "reconnecting", attempts, text, delay)
        val runnable = Runnable {
            retryRunnable = null
            openSocket(config, reason = "retry")
        }
        retryRunnable = runnable
        main.postDelayed(runnable, delay)
    }

    private fun backoffDelay(reconnect: ReconnectConfig, attempt: Int): Long {
        val base = min(
            reconnect.maxDelayMs.toDouble(),
            reconnect.initialDelayMs.toDouble() * reconnect.multiplier.pow(maxOf(0, attempt - 1))
        )
        val jitter = reconnect.jitter.coerceIn(0.0, 1.0)
        val scaled = base * (1 - jitter + Random.nextDouble() * jitter * 2)
        return maxOf(0.0, scaled).toLong()
    }

    // --- Foreground notification ---------------------------------------------

    private fun startAsForeground(config: SocketConfig) {
        val manager = getSystemService(NotificationManager::class.java)
        val channel = NotificationChannel(
            config.notification.channelId,
            config.notification.channelName,
            NotificationManager.IMPORTANCE_LOW
        )
        channel.description = "Keeps the background socket connection alive"
        manager.createNotificationChannel(channel)

        val smallIcon = resources.getIdentifier(config.notification.smallIcon, "drawable", packageName)
            .let { if (it == 0) android.R.drawable.stat_notify_sync else it }

        val notification: Notification = NotificationCompat.Builder(this, config.notification.channelId)
            .setContentTitle(config.notification.title)
            .setContentText(config.notification.text)
            .setSmallIcon(smallIcon)
            .setOngoing(true)
            .setSilent(true)
            .build()

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(NOTIFICATION_ID, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
        } else {
            startForeground(NOTIFICATION_ID, notification)
        }
    }

    private fun emitState(state: String, reason: String, attempt: Int, detail: String?, nextRetryMs: Long?) {
        val payload = JSObject()
            .put("state", state)
            .put("reason", reason)
            .put("attempt", attempt)
        if (detail != null) payload.put("detail", detail)
        if (nextRetryMs != null) payload.put("nextRetryMs", nextRetryMs)
        SocketBridge.emit("stateChange", payload)
    }

    private fun sendResult(sent: Boolean, queued: Boolean, dropped: Boolean): JSObject = JSObject()
        .put("sent", sent)
        .put("queued", queued)
        .put("queueSize", queue.size)
        .put("dropped", dropped)

    companion object {
        const val ACTION_CONNECT = "com.starfishpink.backgroundsocket.CONNECT"
        const val ACTION_DISCONNECT = "com.starfishpink.backgroundsocket.DISCONNECT"
        const val NOTIFICATION_ID = 7401
    }
}
