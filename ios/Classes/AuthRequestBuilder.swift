//
//  AuthRequestBuilder.swift
//  pusher_client
//
//  Created by Romario Chinloy on 10/27/20.
//

import PusherSwiftWithEncryption

class AuthRequestBuilder: AuthRequestBuilderProtocol {
    private let lock = NSLock()
    private var _pusherAuth: PusherAuth
    private var _version = 0
    
    /// Channel name to the version of the headers it was last authorized with.
    private var _attempts = [String: Int]()
    
    init(pusherAuth: PusherAuth) {
        _pusherAuth = pusherAuth
    }
    
    func setHeaders(_ headers: [String: String]) {
        lock.lock()
        defer { lock.unlock() }
        if(headers != _pusherAuth.headers) {
            _pusherAuth.headers = headers
            _version += 1
        }
    }
    
    /// Whether the headers have changed since the channel was last authorized.
    func isOutdated(channelName: String) -> Bool {
        lock.lock()
        defer { lock.unlock() }
        guard let version = _attempts[channelName] else { return false }
        return version < _version
    }
    
    func requestFor(socketID: String, channelName: String) -> URLRequest? {
        lock.lock()
        let pusherAuth = _pusherAuth
        _attempts[channelName] = _version
        lock.unlock()
        
        var request = URLRequest(url: URL(string: pusherAuth.endpoint)!)
        request.httpMethod = "POST"
        do {
            let authRequest = AuthRequest(socket_id: socketID, channel_name: channelName)
            if(pusherAuth.headers.values.contains("application/json")) {
                request.httpBody = try JSONEncoder().encode(authRequest)
            } else {
                request.httpBody = authRequest.valueUrlEncoded!.data(using: String.Encoding.utf8)
            }
            
            pusherAuth.headers.forEach { (key: String, value: String) in
                request.addValue(value, forHTTPHeaderField: key)
            }
            
            return request
        } catch {
            return nil
        }
    }
}
