package com.starfishpink.backgroundsocket

import android.os.Handler
import android.os.Looper
import com.getcapacitor.JSObject

/**
 * The single link between the Capacitor plugin (JS bridge) and the foreground
 * service (socket owner). Events are marshalled onto the main thread before
 * they reach notifyListeners().
 */
object SocketBridge {
    private val main = Handler(Looper.getMainLooper())

    @Volatile
    private var emitter: ((String, JSObject) -> Unit)? = null

    @Volatile
    var config: SocketConfig? = null

    @Volatile
    var service: BackgroundSocketService? = null

    fun attach(listener: (String, JSObject) -> Unit) {
        emitter = listener
    }

    fun detach(listener: (String, JSObject) -> Unit) {
        if (emitter === listener) emitter = null
    }

    fun emit(event: String, payload: JSObject) {
        val target = emitter ?: return
        main.post { target(event, payload) }
    }
}

data class ReconnectConfig(
    val enabled: Boolean = true,
    val initialDelayMs: Long = 1000,
    val maxDelayMs: Long = 30000,
    val multiplier: Double = 2.0,
    val maxAttempts: Int = 0,
    val jitter: Double = 0.2,
)

data class NotificationConfig(
    val title: String = "Background connection",
    val text: String = "Keeping the socket open",
    val channelId: String = "background_socket",
    val channelName: String = "Background connection",
    val smallIcon: String = "ic_stat_icon_config_sample",
)

data class SocketConfig(
    val url: String,
    val headers: Map<String, String> = emptyMap(),
    val protocols: List<String> = emptyList(),
    val heartbeatIntervalMs: Long = 30000,
    val reconnect: ReconnectConfig = ReconnectConfig(),
    val maxQueueSize: Int = 200,
    val keepAliveInBackground: Boolean = true,
    val notification: NotificationConfig = NotificationConfig(),
)
