package websocket

// numericOptionFields lists bounded numeric options normalized against defaults.
func numericOptionFields() []string {
	return []string{"PongTimeout", "HandshakeTimeout", "MessageTimeout", "CloseTimeout", "MaxMessageBytes", "MaxResultBytes", "InboundBufferMessages", "InboundBufferBytes", "InboundMessagesPerSecond", "InboundBurst", "RecheckInterval", "CallbackTimeout", "HeartbeatInterval", "WriteTimeout", "MaxConnectionLifetime", "ShutdownTimeout", "ReconnectMinDelay", "ReconnectMaxDelay", "RetryInterval", "MaxEventBytes", "ClientBufferEvents", "ClientBufferBytes", "MaxConnections", "MaxConnectionsPerIdentity", "MaxChannelsPerConnection", "MaxActiveChannels", "MaxURLBytes"}
}
