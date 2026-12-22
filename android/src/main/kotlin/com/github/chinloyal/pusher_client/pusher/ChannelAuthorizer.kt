package com.github.chinloyal.pusher_client.pusher

import com.pusher.client.AuthorizationFailureException
import com.pusher.client.util.ConnectionFactory
import com.pusher.client.util.HttpAuthorizer
import java.util.concurrent.ConcurrentHashMap

/**
 * Remembers which channels were rejected, and with which version of the headers,
 * so they can be authorized again once the headers have changed.
 */
class ChannelAuthorizer(endpoint: String, connectionFactory: ConnectionFactory) :
        HttpAuthorizer(endpoint, connectionFactory) {
    private var _headers: Map<String, String> = emptyMap()

    @Volatile
    private var _version = 0

    // Channel name to the version of the headers it was rejected with.
    private val _rejected = ConcurrentHashMap<String, Int>()

    override fun setHeaders(headers: Map<String, String>) {
        super.setHeaders(headers)
        if (headers != _headers) {
            _headers = headers
            _version++
        }
    }

    override fun authorize(channelName: String, socketId: String): String {
        val version = _version
        try {
            val response = super.authorize(channelName, socketId)
            _rejected.remove(channelName)
            return response
        } catch (e: AuthorizationFailureException) {
            _rejected[channelName] = version
            throw e
        }
    }

    /**
     * The channels rejected with older headers than the current ones
     */
    fun outdatedRejections(): List<String> = _rejected.filterValues { it < _version }.keys.toList()

    fun forget(channelName: String) {
        _rejected.remove(channelName)
    }
}
