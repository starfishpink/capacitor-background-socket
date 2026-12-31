package com.starfishpink.backgroundsocket

import android.content.Intent
import androidx.core.content.ContextCompat
import com.getcapacitor.JSObject
import com.getcapacitor.Plugin
import com.getcapacitor.PluginCall
import com.getcapacitor.PluginMethod
import com.getcapacitor.annotation.CapacitorPlugin
import org.json.JSONObject

/**
 * JS-facing bridge. All socket work happens in BackgroundSocketService; this
 * class only translates the plugin call into a SocketConfig and forwards
 * events from SocketBridge to Capacitor listeners ("message", "stateChange").
 */
@CapacitorPlugin(name = "BackgroundSocket")
class BackgroundSocketPlugin : Plugin() {

    private val emitter: (String, JSObject) -> Unit = { event, payload -> notifyListeners(event, payload) }

    override fun load() {
        SocketBridge.attach(emitter)
    }

    override fun handleOnDestroy() {
        SocketBridge.detach(emitter)
    }

    @PluginMethod
    fun connect(call: PluginCall) {
        val url = call.getString("url")
        if (url.isNullOrBlank()) {
            call.reject("url is required")
            return
        }
        SocketBridge.config = parseConfig(call, url)
        val intent = Intent(context, BackgroundSocketService::class.java)
            .setAction(BackgroundSocketService.ACTION_CONNECT)
        ContextCompat.startForegroundService(context, intent)
        call.resolve(JSObject().put("state", "connecting"))
    }

    @PluginMethod
    fun send(call: PluginCall) {
        val data = call.getString("data")
        if (data == null) {
            call.reject("data is required")
            return
        }
        val queueIfOffline = call.getBoolean("queueIfOffline", true) ?: true
        val service = SocketBridge.service
        if (service == null) {
            // The service is not running (never connected or already stopped).
            call.resolve(JSObject().put("sent", false).put("queued", false).put("queueSize", 0).put("dropped", false))
            return
        }
        call.resolve(service.sendFromClient(data, queueIfOffline))
    }

    @PluginMethod
    fun disconnect(call: PluginCall) {
        val service = SocketBridge.service
        if (service != null) {
            service.disconnectFromClient()
        } else {
            context.startService(
                Intent(context, BackgroundSocketService::class.java)
                    .setAction(BackgroundSocketService.ACTION_DISCONNECT)
            )
        }
        call.resolve()
    }

    @PluginMethod
    fun status(call: PluginCall) {
        val service = SocketBridge.service
        if (service != null) {
            call.resolve(service.statusFromClient())
            return
        }
        call.resolve(
            JSObject()
                .put("state", "closed")
                .put("queued", 0)
                .put("url", SocketBridge.config?.url)
                .put("connectedAt", JSONObject.NULL)
                .put("attempts", 0)
                .put("native", true)
        )
    }

    private fun parseConfig(call: PluginCall, url: String): SocketConfig {
        val headers = LinkedHashMap<String, String>()
        call.getObject("headers")?.let { obj ->
            for (key in obj.keys()) headers[key] = obj.getString(key)
        }
        val protocols = ArrayList<String>()
        call.getArray("protocols")?.let { array ->
            for (index in 0 until array.length()) protocols.add(array.getString(index))
        }
        val reconnectObj = call.getObject("reconnect") ?: JSObject()
        val reconnect = ReconnectConfig(
            enabled = reconnectObj.getBoolean("enabled") ?: true,
            initialDelayMs = (reconnectObj.getNumber("initialDelayMs") ?: 1000).toLong(),
            maxDelayMs = (reconnectObj.getNumber("maxDelayMs") ?: 30000).toLong(),
            multiplier = (reconnectObj.getNumber("multiplier") ?: 2.0).toDouble(),
            maxAttempts = (reconnectObj.getNumber("maxAttempts") ?: 0).toInt(),
            jitter = (reconnectObj.getNumber("jitter") ?: 0.2).toDouble(),
        )
        val notificationObj = call.getObject("notification") ?: JSObject()
        val notification = NotificationConfig(
            title = notificationObj.getString("title") ?: NotificationConfig().title,
            text = notificationObj.getString("text") ?: NotificationConfig().text,
            channelId = notificationObj.getString("channelId") ?: NotificationConfig().channelId,
            channelName = notificationObj.getString("channelName") ?: NotificationConfig().channelName,
            smallIcon = notificationObj.getString("smallIcon") ?: NotificationConfig().smallIcon,
        )
        return SocketConfig(
            url = url,
            headers = headers,
            protocols = protocols,
            heartbeatIntervalMs = (call.getNumber("heartbeatIntervalMs") ?: 30000).toLong(),
            reconnect = reconnect,
            maxQueueSize = (call.getNumber("maxQueueSize") ?: 200).toInt(),
            keepAliveInBackground = call.getBoolean("keepAliveInBackground") ?: true,
            notification = notification,
        )
    }
}
